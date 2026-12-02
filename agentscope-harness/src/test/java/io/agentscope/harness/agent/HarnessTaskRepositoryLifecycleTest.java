/*
 * Copyright 2024-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.agentscope.harness.agent;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.agentscope.core.agent.AgentBase;
import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.core.interruption.InterruptContext;
import io.agentscope.core.journal.InMemoryThreadJournalStore;
import io.agentscope.core.message.AssistantMessage;
import io.agentscope.core.message.Msg;
import io.agentscope.core.message.TextBlock;
import io.agentscope.core.model.ChatResponse;
import io.agentscope.core.model.GenerateOptions;
import io.agentscope.core.model.Model;
import io.agentscope.core.model.ToolSchema;
import io.agentscope.core.state.AgentState;
import io.agentscope.core.state.AgentStateStore;
import io.agentscope.core.state.InMemoryAgentStateStore;
import io.agentscope.harness.agent.filesystem.local.LocalFilesystem;
import io.agentscope.harness.agent.filesystem.remote.store.BaseStore;
import io.agentscope.harness.agent.filesystem.remote.store.InMemoryStore;
import io.agentscope.harness.agent.middleware.DynamicSubagentsMiddleware;
import io.agentscope.harness.agent.middleware.SubagentsMiddleware;
import io.agentscope.harness.agent.subagent.task.TaskRepository;
import io.agentscope.harness.agent.subagent.task.TaskRunSpec;
import io.agentscope.harness.agent.subagent.task.TaskStatus;
import io.agentscope.harness.agent.subagent.task.WorkspaceTaskRepository;
import io.agentscope.harness.agent.tool.AgentSpawnTool;
import io.agentscope.harness.agent.workspace.WorkspaceManager;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

class HarnessTaskRepositoryLifecycleTest {

    @TempDir Path workspace;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void explicitRepositoryRemainsUsableAfterAgentClose(boolean dynamic) throws Exception {
        try (var manager = taskWorkspace()) {
            var shared = WorkspaceTaskRepository.forTests(manager, "request-agent");
            try {
                assertSharedRepositorySurvives(builder(dynamic).taskRepository(shared), shared);
            } finally {
                shared.shutdown();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void distributedRepositoryRemainsUsableAfterAgentClose(boolean dynamic) throws Exception {
        try (var manager = taskWorkspace()) {
            var shared = WorkspaceTaskRepository.forTests(manager, "request-agent");
            try {
                assertSharedRepositorySurvives(
                        builder(dynamic).distributedStore(store(shared)), shared);
            } finally {
                shared.shutdown();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void defaultRepositoryIsClosedWithoutAffectingTheNextBuild(boolean dynamic) throws Exception {
        assertDefaultRepositoryIsOwned(builder(dynamic));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void nullDistributedRepositoryFallsBackToAnOwnedRepository(boolean dynamic) throws Exception {
        assertDefaultRepositoryIsOwned(builder(dynamic).distributedStore(store(null)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void explicitRepositoryTakesPrecedenceOverDistributedRepository(boolean dynamic)
            throws Exception {
        try (var manager = taskWorkspace()) {
            var shared = WorkspaceTaskRepository.forTests(manager, "request-agent");
            var resolutions = new AtomicInteger();
            DistributedStore store =
                    new TestStore(null) {
                        @Override
                        public TaskRepository taskRepository() {
                            resolutions.incrementAndGet();
                            throw new AssertionError("Explicit repository must take precedence");
                        }
                    };
            try {
                assertSharedRepositorySurvives(
                        builder(dynamic).distributedStore(store).taskRepository(shared), shared);
                assertEquals(0, resolutions.get());
            } finally {
                shared.shutdown();
            }
        }
    }

    @Test
    void disablingSubagentsDoesNotCloseAnUnusedRepository() throws Exception {
        try (var manager = taskWorkspace()) {
            var shared = WorkspaceTaskRepository.forTests(manager, "request-agent");
            try {
                try (var agent = builder(true).taskRepository(shared).disableSubagents().build()) {
                    assertNull(agent.getTaskRepository());
                }
                assertEquals("still available", submit(shared, "unused", "still available"));
            } finally {
                shared.shutdown();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Timeout(20)
    void closeDrainsOwnedChildrenWithoutWaitingForUnrelatedSharedTasks(boolean dynamic)
            throws Exception {
        assertActiveChildSurvivesClose(dynamic, false);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Timeout(20)
    void closeReleasesChildrenAfterTaskFailure(boolean dynamic) throws Exception {
        assertActiveChildSurvivesClose(dynamic, true);
    }

    private void assertActiveChildSurvivesClose(boolean dynamic, boolean fail) throws Exception {
        try (var manager = taskWorkspace()) {
            var shared = WorkspaceTaskRepository.forTests(manager, "request-agent");
            var child = new PendingAgent();
            var unrelated = new CompletableFuture<String>();
            var closer = Executors.newSingleThreadExecutor();
            try (var agent =
                    builder(dynamic)
                            .taskRepository(shared)
                            .subagentFactory("worker", ignored -> child)
                            .build()) {
                try {
                    var context =
                            RuntimeContext.builder()
                                    .userId("owner")
                                    .sessionId("request")
                                    .agentState(
                                            AgentState.builder()
                                                    .userId("owner")
                                                    .sessionId("request")
                                                    .build())
                                    .put(TaskRepository.SUPPRESS_COMPLETION_CALLBACK, true)
                                    .build();
                    shared.putTask(
                            context,
                            "unrelated",
                            "other-agent",
                            "other-request",
                            new TaskRunSpec.LocalTaskRunSpec(unrelated::join));
                    var tool = spawnTool(agent);
                    tool.agentSpawn(
                                    context,
                                    context.getAgentState(),
                                    "worker",
                                    "work",
                                    false,
                                    null,
                                    0,
                                    null)
                            .block();
                    assertTrue(child.entered.await(5, TimeUnit.SECONDS));
                    var task = shared.listTasks(context, "request", null).iterator().next();
                    var closing = closer.submit(agent::close);
                    assertThrows(
                            TimeoutException.class, () -> closing.get(100, TimeUnit.MILLISECONDS));
                    assertEquals(0, child.closes.get());

                    if (fail) {
                        child.completion.completeExceptionally(
                                new IllegalStateException("task failed"));
                    } else {
                        child.completion.complete(new AssistantMessage("child result"));
                    }
                    closing.get(5, TimeUnit.SECONDS);
                    assertTrue(task.waitForCompletion(5_000));
                    assertEquals(
                            fail ? TaskStatus.FAILED : TaskStatus.COMPLETED, task.getTaskStatus());
                    assertEquals(fail ? null : "child result", task.getResult());
                    assertFalse(child.closedWhileActive.get());
                    assertEquals(1, child.closes.get());
                    assertFalse(unrelated.isDone());
                    assertEquals(
                            "still available", submit(shared, "after-close", "still available"));
                } finally {
                    child.completion.complete(new AssistantMessage("cleanup"));
                    unrelated.complete("cleanup");
                    closer.shutdownNow();
                }
            } finally {
                shared.shutdown();
            }
        }
    }

    private static AgentSpawnTool spawnTool(HarnessAgent agent) {
        return agent.getDelegate().getMiddlewares().stream()
                .flatMap(
                        middleware -> {
                            if (middleware instanceof SubagentsMiddleware sm) {
                                return sm.getTools().stream();
                            }
                            if (middleware instanceof DynamicSubagentsMiddleware dm) {
                                return dm.getTools().stream();
                            }
                            return java.util.stream.Stream.empty();
                        })
                .filter(AgentSpawnTool.class::isInstance)
                .map(AgentSpawnTool.class::cast)
                .findFirst()
                .orElseThrow();
    }

    private static class PendingAgent extends AgentBase implements AutoCloseable {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CompletableFuture<Msg> completion = new CompletableFuture<>();
        private final AtomicInteger closes = new AtomicInteger();
        private final AtomicBoolean closedWhileActive = new AtomicBoolean();

        private PendingAgent() {
            super("worker");
        }

        @Override
        protected Mono<Msg> doCall(List<Msg> messages) {
            entered.countDown();
            return Mono.fromFuture(completion);
        }

        @Override
        protected Mono<Msg> handleInterrupt(InterruptContext context, Msg... originalArgs) {
            return Mono.empty();
        }

        @Override
        public void close() {
            closes.incrementAndGet();
            if (!completion.isDone()) {
                closedWhileActive.set(true);
                completion.completeExceptionally(new IllegalStateException("child closed early"));
            }
        }
    }

    private void assertSharedRepositorySurvives(
            HarnessAgent.Builder builder, TaskRepository repository) throws Exception {
        try (var first = builder.build()) {
            assertSame(repository, first.getTaskRepository());
            assertEquals("first result", submit(repository, "first", "first result"));
        }
        try (var second = builder.build()) {
            assertSame(repository, second.getTaskRepository());
            assertEquals(
                    "second result",
                    assertDoesNotThrow(() -> submit(repository, "second", "second result")));
        }
        assertEquals(
                "owner result",
                assertDoesNotThrow(() -> submit(repository, "owner", "owner result")));
    }

    private void assertDefaultRepositoryIsOwned(HarnessAgent.Builder builder) throws Exception {
        TaskRepository firstRepository;
        try (var first = builder.build()) {
            firstRepository = first.getTaskRepository();
            assertEquals("first result", submit(firstRepository, "first", "first result"));
        }
        assertThrows(
                RejectedExecutionException.class,
                () -> submit(firstRepository, "closed", "must not run"));
        TaskRepository secondRepository;
        try (var second = builder.build()) {
            secondRepository = second.getTaskRepository();
            assertNotSame(firstRepository, secondRepository);
            assertEquals("second result", submit(secondRepository, "second", "second result"));
        }
        assertThrows(
                RejectedExecutionException.class,
                () -> submit(secondRepository, "closed", "must not run"));
    }

    private HarnessAgent.Builder builder(boolean dynamic) {
        var builder =
                HarnessAgent.builder()
                        .name("request-agent")
                        .model(new OfflineModel())
                        .workspace(workspace.resolve("agent"))
                        .stateStore(new InMemoryAgentStateStore())
                        .threadJournalStore(new InMemoryThreadJournalStore())
                        .disableMemoryHooks()
                        .disableWorkspaceContext()
                        .disableDefaultWorkspaceSkills()
                        .disableWebTools()
                        .disableToolsConfig()
                        .enableAgentTracingLog(false);
        if (!dynamic) {
            builder.disableDynamicSubagents();
        }
        return builder;
    }

    private WorkspaceManager taskWorkspace() throws Exception {
        Path root = Files.createDirectories(workspace.resolve("tasks"));
        return new WorkspaceManager(root, new LocalFilesystem(root, true, 10), null);
    }

    private static DistributedStore store(TaskRepository repository) {
        return new TestStore(repository);
    }

    private static String submit(TaskRepository repository, String id, String result)
            throws InterruptedException {
        var context =
                RuntimeContext.builder()
                        .sessionId("request")
                        .put(TaskRepository.SUPPRESS_COMPLETION_CALLBACK, true)
                        .build();
        var task =
                repository.putTask(
                        context,
                        id,
                        "worker",
                        "request",
                        new TaskRunSpec.LocalTaskRunSpec(() -> result));
        assertTrue(task.waitForCompletion(2_000), "Local task must complete");
        return task.getResult();
    }

    private static class TestStore implements DistributedStore {
        private final AgentStateStore states = new InMemoryAgentStateStore();
        private final BaseStore files = new InMemoryStore();
        private final TaskRepository repository;

        private TestStore(TaskRepository repository) {
            this.repository = repository;
        }

        @Override
        public AgentStateStore agentStateStore() {
            return states;
        }

        @Override
        public BaseStore baseStore() {
            return files;
        }

        @Override
        public TaskRepository taskRepository() {
            return repository;
        }
    }

    private static class OfflineModel implements Model {
        @Override
        public String getModelName() {
            return "offline";
        }

        @Override
        public Flux<ChatResponse> stream(
                List<Msg> messages, List<ToolSchema> tools, GenerateOptions options) {
            return Flux.just(
                    ChatResponse.builder()
                            .content(List.of(TextBlock.builder().text("ok").build()))
                            .finishReason("stop")
                            .build());
        }
    }
}
