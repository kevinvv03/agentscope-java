/*
 * Copyright 2024-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.agentscope.harness.agent;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import io.agentscope.core.ReActAgent;
import io.agentscope.core.agent.Agent;
import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.core.message.Msg;
import io.agentscope.core.message.TextBlock;
import io.agentscope.core.message.ToolResultState;
import io.agentscope.core.model.ChatResponse;
import io.agentscope.core.model.GenerateOptions;
import io.agentscope.core.model.Model;
import io.agentscope.core.model.ToolSchema;
import io.agentscope.core.state.AgentState;
import io.agentscope.core.state.InMemoryAgentStateStore;
import io.agentscope.harness.agent.filesystem.local.LocalFilesystem;
import io.agentscope.harness.agent.filesystem.remote.store.InMemoryStore;
import io.agentscope.harness.agent.middleware.DynamicSubagentsMiddleware;
import io.agentscope.harness.agent.middleware.SubagentsMiddleware;
import io.agentscope.harness.agent.subagent.SubagentDeclaration;
import io.agentscope.harness.agent.subagent.SubagentFactory;
import io.agentscope.harness.agent.subagent.task.BackgroundTask;
import io.agentscope.harness.agent.subagent.task.TaskRepository;
import io.agentscope.harness.agent.subagent.task.TaskRunSpec;
import io.agentscope.harness.agent.subagent.task.TaskStatus;
import io.agentscope.harness.agent.subagent.task.WorkspaceTaskRepository;
import io.agentscope.harness.agent.tool.AgentSpawnTool;
import io.agentscope.harness.agent.workspace.WorkspaceManager;
import java.lang.reflect.Field;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Timeout(30)
class HarnessTaskRepositoryOwnershipTest {

    @TempDir Path temp;

    private static final Model MODEL =
            new Model() {
                @Override
                public String getModelName() {
                    return "local-test";
                }

                @Override
                public Flux<ChatResponse> stream(
                        List<Msg> messages, List<ToolSchema> tools, GenerateOptions options) {
                    return Flux.just(
                            new ChatResponse(
                                    "test",
                                    List.of(TextBlock.builder().text("done").build()),
                                    null,
                                    Map.of(),
                                    "stop"));
                }
            };

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void closingBorrowerLeavesSharedRepositoryUsable(boolean dynamic, boolean viaStore)
            throws Exception {
        WorkspaceManager workspace = new WorkspaceManager(temp.resolve("shared"));
        WorkspaceTaskRepository shared = new WorkspaceTaskRepository(workspace, "parent");
        DistributedStore store = viaStore ? store(shared) : null;
        HarnessAgent a = agent("a", dynamic, viaStore ? null : shared, store);
        HarnessAgent b = agent("b", dynamic, viaStore ? null : shared, store);
        RuntimeContext context =
                RuntimeContext.builder().userId("user-b").sessionId("parent-b").build();
        AtomicInteger callbacks = new AtomicInteger();
        CountDownLatch callback = new CountDownLatch(1);
        shared.setCompletionCallback(
                (rc, id, child, session, result) -> {
                    callbacks.incrementAndGet();
                    callback.countDown();
                });
        try {
            assertSame(shared, repository(a));
            assertSame(shared, repository(b));
            assertEquals(dynamic, middleware(a) instanceof DynamicSubagentsMiddleware);
            a.close();

            var result =
                    spawnTool(b)
                            .agentSpawn(context, null, "worker", "work", null, 0, false)
                            .block(Duration.ofSeconds(10));
            assertEquals(ToolResultState.SUCCESS, result.getState());
            BackgroundTask task = shared.listTasks(context, "parent-b", null).iterator().next();
            assertTrue(task.waitForCompletion(5000));
            assertEquals("done", task.getResult());
            assertTrue(callback.await(5, TimeUnit.SECONDS));
            assertEquals(1, callbacks.get());
            var record =
                    workspace
                            .readTaskRecord(context, "parent", "parent-b", task.getTaskId())
                            .orElseThrow();
            assertEquals(TaskStatus.COMPLETED, record.getStatus());
            assertEquals("done", shared.getTask(context, "parent-b", task.getTaskId()).getResult());
            assertFalse(maintenance(shared).isShutdown());
            b.close();
            assertFalse(maintenance(shared).isShutdown());
        } finally {
            b.close();
            shared.shutdown();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void storeWithoutRepositoryStillCreatesAndClosesOwnedRepositories(boolean dynamic)
            throws Exception {
        DistributedStore store = store(null);
        HarnessAgent a = agent("a", dynamic, null, store);
        HarnessAgent b = agent("b", dynamic, null, store);
        try {
            WorkspaceTaskRepository owned = (WorkspaceTaskRepository) repository(a);
            assertNotSame(owned, repository(b));
            a.close();
            assertTrue(maintenance(owned).isShutdown());
            assertTrue(((ExecutorService) field(owned, "executor")).isShutdown());
            BackgroundTask task =
                    repository(b)
                            .putTask(
                                    RuntimeContext.empty(),
                                    "live",
                                    "worker",
                                    "parent-b",
                                    new TaskRunSpec.LocalTaskRunSpec(() -> "live"));
            assertTrue(task.waitForCompletion(5000));
            assertEquals("live", task.getResult());
        } finally {
            b.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void explicitRepositoryTakesPrecedenceOverStoreAndRemainsBorrowed(boolean dynamic)
            throws Exception {
        WorkspaceTaskRepository explicit =
                new WorkspaceTaskRepository(
                        new WorkspaceManager(temp.resolve("explicit")), "parent");
        WorkspaceTaskRepository distributed =
                new WorkspaceTaskRepository(
                        new WorkspaceManager(temp.resolve("distributed")), "parent");
        HarnessAgent agent = agent("a", dynamic, explicit, store(distributed));
        try {
            assertSame(explicit, repository(agent));
            agent.close();
            assertFalse(maintenance(explicit).isShutdown());
            assertFalse(maintenance(distributed).isShutdown());
        } finally {
            explicit.shutdown();
            distributed.shutdown();
        }
    }

    @Test
    void borrowedRepositoryKeepsMaintenanceWithExternalExecutor() throws Exception {
        ExecutorService executor = pool();
        WorkspaceTaskRepository shared =
                new WorkspaceTaskRepository(
                        new WorkspaceManager(temp.resolve("shared")), "parent", executor);
        HarnessAgent agent = agent("a", false, shared, null);
        try {
            agent.close();
            assertFalse(executor.isShutdown());
            assertFalse(maintenance(shared).isShutdown());
        } finally {
            shared.shutdown();
            executor.shutdownNow();
        }
    }

    @Test
    void idleBorrowerDoesNotWaitForOtherBorrowersTask() throws Exception {
        WorkspaceTaskRepository shared =
                new WorkspaceTaskRepository(new WorkspaceManager(temp.resolve("shared")), "parent");
        HarnessAgent a = agent("a", false, shared, null);
        CountDownLatch entered = new CountDownLatch(1);
        CompletableFuture<String> completion = new CompletableFuture<>();
        ExecutorService closer = pool();
        try {
            BackgroundTask task =
                    shared.putTask(
                            RuntimeContext.empty(),
                            "running-b",
                            "worker",
                            "parent-b",
                            new TaskRunSpec.LocalTaskRunSpec(
                                    () -> {
                                        entered.countDown();
                                        return completion.join();
                                    }));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            closer.submit(a::close).get(5, TimeUnit.SECONDS);
            assertEquals(TaskStatus.RUNNING, task.getTaskStatus());
            completion.complete("finished-b");
            assertTrue(task.waitForCompletion(5000));
            assertEquals("finished-b", task.getResult());
        } finally {
            completion.complete("cleanup");
            closer.shutdownNow();
            shared.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void closingHarnessDrainsItsOwnChildAndPreservesPersistedResultAndCallback(
            boolean dynamic, boolean reusable) throws Exception {
        WorkspaceManager workspace = new WorkspaceManager(temp.resolve("shared"));
        WorkspaceTaskRepository shared = new WorkspaceTaskRepository(workspace, "parent");
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch callback = new CountDownLatch(1);
        CompletableFuture<Msg> completion = new CompletableFuture<>();
        AtomicInteger closed = new AtomicInteger();
        AtomicInteger callbacks = new AtomicInteger();
        Agent child = mock(Agent.class, withSettings().extraInterfaces(AutoCloseable.class));
        when(child.getAgentId()).thenReturn("worker");
        when(child.getName()).thenReturn("worker");
        when(child.call(anyList()))
                .thenReturn(
                        Mono.defer(
                                () -> {
                                    entered.countDown();
                                    return Mono.fromFuture(completion);
                                }));
        doAnswer(
                        invocation -> {
                            closed.incrementAndGet();
                            return null;
                        })
                .when((AutoCloseable) child)
                .close();
        HarnessAgent a = builder("a", dynamic, shared, null, rc -> child).build();
        RuntimeContext context =
                RuntimeContext.builder()
                        .userId("owner")
                        .sessionId("parent-a")
                        .agentState(
                                AgentState.builder().userId("owner").sessionId("parent-a").build())
                        .build();
        AgentSpawnTool tool = spawnTool(a);
        ExecutorService closer = pool();
        shared.setCompletionCallback(
                (rc, id, agent, session, result) -> {
                    callbacks.incrementAndGet();
                    callback.countDown();
                });
        try {
            tool.agentSpawn(
                            context,
                            context.getAgentState(),
                            "worker",
                            "work",
                            reusable,
                            null,
                            0,
                            null)
                    .block(Duration.ofSeconds(10));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertEquals(1, context.getAgentState().getToolContext().getSpawnRegistry().size());
            BackgroundTask task = shared.listTasks(context, "parent-a", null).iterator().next();
            var closing = closer.submit(a::close);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while ((!(Boolean) field(tool, "closed")
                            || !((Map<?, ?>) field(tool, "registries")).isEmpty())
                    && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }
            assertTrue((Boolean) field(tool, "closed"));
            assertTrue(((Map<?, ?>) field(tool, "registries")).isEmpty());
            assertThrows(TimeoutException.class, () -> closing.get(100, TimeUnit.MILLISECONDS));
            assertEquals(0, closed.get());
            completion.complete(
                    Msg.builder()
                            .role(io.agentscope.core.message.MsgRole.ASSISTANT)
                            .textContent("finished-a")
                            .build());
            closing.get(5, TimeUnit.SECONDS);
            assertEquals(1, closed.get());
            assertTrue(task.waitForCompletion(5000));
            assertEquals(
                    reusable ? 1 : 0,
                    context.getAgentState().getToolContext().getSpawnRegistry().size());
            assertEquals("finished-a", task.getResult());
            assertTrue(callback.await(5, TimeUnit.SECONDS));
            assertEquals(1, callbacks.get());
            assertEquals(
                    TaskStatus.COMPLETED,
                    workspace
                            .readTaskRecord(context, "parent", "parent-a", task.getTaskId())
                            .orElseThrow()
                            .getStatus());
            assertFalse(maintenance(shared).isShutdown());
        } finally {
            completion.complete(Msg.builder().textContent("cleanup").build());
            closer.shutdownNow();
            a.close();
            shared.shutdown();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void closingHarnessFromSynchronousReplyDoesNotWaitForSameCall(boolean reusable)
            throws Exception {
        WorkspaceTaskRepository shared =
                new WorkspaceTaskRepository(new WorkspaceManager(temp.resolve("shared")), "parent");
        CompletableFuture<Msg> completion = new CompletableFuture<>();
        AtomicInteger closed = new AtomicInteger();
        Agent child = mock(Agent.class, withSettings().extraInterfaces(AutoCloseable.class));
        when(child.getAgentId()).thenReturn("worker");
        when(child.getName()).thenReturn("worker");
        when(child.call(anyList())).thenReturn(Mono.fromFuture(completion));
        doAnswer(
                        invocation -> {
                            closed.incrementAndGet();
                            return null;
                        })
                .when((AutoCloseable) child)
                .close();
        HarnessAgent parent = builder("parent", false, shared, null, rc -> child).build();
        AgentState state = AgentState.builder().userId("owner").sessionId("parent-session").build();
        RuntimeContext context =
                RuntimeContext.builder()
                        .userId("owner")
                        .sessionId("parent-session")
                        .agentState(state)
                        .build();
        ExecutorService finisher = pool();
        try {
            var result =
                    spawnTool(parent)
                            .agentSpawn(context, state, "worker", "work", reusable, null, 5, null)
                            .doOnNext(reply -> parent.close())
                            .toFuture();
            var finishing =
                    finisher.submit(
                            () ->
                                    completion.complete(
                                            Msg.builder()
                                                    .role(
                                                            io.agentscope.core.message.MsgRole
                                                                    .ASSISTANT)
                                                    .textContent("finished")
                                                    .build()));

            String output =
                    ((TextBlock) result.get(5, TimeUnit.SECONDS).getOutput().get(0)).getText();
            assertTrue(output.contains("status: ok\nreply:\nfinished"));
            finishing.get(5, TimeUnit.SECONDS);
            assertEquals(1, closed.get());
            assertEquals(reusable ? 1 : 0, state.getToolContext().getSpawnRegistry().size());
            assertTrue(shared.listTasks(context, context.getSessionId(), null).isEmpty());
            assertFalse(maintenance(shared).isShutdown());
        } finally {
            finisher.shutdownNow();
            assertTrue(finisher.awaitTermination(5, TimeUnit.SECONDS));
            parent.close();
            shared.shutdown();
        }
    }

    private HarnessAgent agent(
            String name, boolean dynamic, TaskRepository repo, DistributedStore store) {
        return builder(
                        name,
                        dynamic,
                        repo,
                        store,
                        rc ->
                                ReActAgent.builder()
                                        .name("worker")
                                        .model(MODEL)
                                        .stateStore(new InMemoryAgentStateStore())
                                        .build())
                .build();
    }

    private HarnessAgent.Builder builder(
            String name,
            boolean dynamic,
            TaskRepository repo,
            DistributedStore store,
            SubagentFactory factory) {
        var builder =
                HarnessAgent.builder()
                        .name(name)
                        .model(MODEL)
                        .workspace(temp.resolve(name))
                        .abstractFilesystem(new LocalFilesystem(temp.resolve(name)))
                        .stateStore(new InMemoryAgentStateStore())
                        .subagentFactory(
                                SubagentDeclaration.builder()
                                        .name("worker")
                                        .description("worker")
                                        .build(),
                                factory);
        if (!dynamic) {
            builder.disableDynamicSubagents();
        }
        if (repo != null) {
            builder.taskRepository(repo);
        }
        if (store != null) {
            builder.distributedStore(store);
        }
        return builder;
    }

    private static DistributedStore store(TaskRepository repo) {
        return DistributedStore.builder()
                .agentStateStore(new InMemoryAgentStateStore())
                .baseStore(new InMemoryStore())
                .taskRepository(repo)
                .build();
    }

    private static Object middleware(HarnessAgent agent) throws Exception {
        return field(agent, "subagentMiddleware");
    }

    private static TaskRepository repository(HarnessAgent agent) throws Exception {
        Object middleware = middleware(agent);
        return middleware instanceof SubagentsMiddleware sm
                ? sm.getTaskRepository()
                : ((DynamicSubagentsMiddleware) middleware).getTaskRepository();
    }

    private static AgentSpawnTool spawnTool(HarnessAgent agent) throws Exception {
        Object middleware = middleware(agent);
        List<Object> tools =
                middleware instanceof SubagentsMiddleware sm
                        ? sm.getTools()
                        : ((DynamicSubagentsMiddleware) middleware).getTools();
        return tools.stream()
                .filter(AgentSpawnTool.class::isInstance)
                .map(AgentSpawnTool.class::cast)
                .findFirst()
                .orElseThrow();
    }

    private static ScheduledExecutorService maintenance(WorkspaceTaskRepository repository)
            throws Exception {
        return (ScheduledExecutorService) field(repository, "maintenanceScheduler");
    }

    private static Object field(Object target, String name) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    private static ExecutorService pool() {
        return new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
    }
}
