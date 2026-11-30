defmodule Arbor.ACP.Adapters.CodexHomeLifecycleTest do
  use ExUnit.Case, async: true
  alias Arbor.ACP.Adapters.Codex
  import Arbor.ACP.TestHelpers, only: [wait_until: 2]

  @down_timeout 30_000
  @removal_timeout 30_000

  test "closing the last thread retains the private home until the connection owner exits" do
    parent = self()

    {owner, monitor} =
      spawn_monitor(fn ->
        {:ok, state} = Codex.init(cwd: File.cwd!())
        home = state.opts[:codex_home]
        File.write!(Path.join(home, "connection-data"), "keep")

        {:ok, data, state} =
          Codex.translate_outbound(
            %{"id" => 1, "method" => "session/new", "params" => %{"cwd" => File.cwd!()}},
            state
          )

        native = data |> IO.iodata_to_binary() |> Jason.decode!()

        {:messages, _, state} =
          Codex.translate_inbound(
            Jason.encode!(%{"id" => native["id"], "result" => %{"thread" => %{"id" => "t"}}}),
            state
          )

        {:messages_and_write, _, _, state} =
          Codex.translate_outbound(
            %{"method" => "session/close", "params" => %{"sessionId" => "t"}},
            state
          )

        send(
          parent,
          {:thread_closed, home, File.read(Path.join(home, "connection-data")),
           Codex.env(state.opts)["CODEX_HOME"], state.sessions}
        )

        receive do
          :stop -> :ok
        end
      end)

    # The owner does about forty serialized :file_server_2 calls (home setup,
    # one read_link per cwd component) and loads the adapter modules through
    # :code_server. In the full async suite those two singletons are shared
    # with every other test, so the sequence has no useful deadline of its
    # own: it took 0.2-1.1s on a quiet machine and 2-11s under CPU load. Wait
    # for the owner's report or its death instead of for a fixed interval; the
    # ExUnit test timeout bounds a hang.
    closed =
      receive do
        {:thread_closed, _, _, _, _} = message -> message
        {:DOWN, ^monitor, :process, ^owner, reason} -> {:owner_exited, reason}
      end

    assert {:thread_closed, home, {:ok, "keep"}, home, %{}} = closed
    assert File.dir?(home)
    refute_received {:DOWN, ^monitor, :process, ^owner, _}
    send(owner, :stop)
    assert_receive {:DOWN, ^monitor, :process, ^owner, :normal}, @down_timeout

    # Removal happens in RuntimeHome's unlinked watcher after the owner's DOWN
    # and queues on the same file server (0.7-1.9s under load), so this
    # deadline only bounds a removal that never happens.
    assert :ok = wait_until(fn -> not File.exists?(home) end, timeout: @removal_timeout)
  end
end
