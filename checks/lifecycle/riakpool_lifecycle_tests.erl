-module(riakpool_lifecycle_tests).
-include_lib("eunit/include/eunit.hrl").

normal_return_test() ->
    pool(1, fun() ->
        {ok, Socket} = socket(),
        ?assertEqual({ok, Socket}, socket()),
        ?assertEqual(1, riakpool:count())
    end).

concurrent_fifo_test() ->
    pool(2, fun() ->
        {A, First} = hold(),
        {B, Second} = hold(),
        ?assertNotEqual(First, Second),
        C = queue_hold(1),
        D = queue_hold(2),
        ?assertEqual(2, riakpool:count()),
        release(B),
        ?assertEqual(Second, acquired(C)),
        release(A),
        ?assertEqual(First, acquired(D)),
        release(C),
        release(D),
        ?assertEqual(2, riakpool:count())
    end).

cancel_waiter_test() ->
    pool(1, fun() ->
        {A, Socket} = hold(),
        B = queue_hold(1),
        kill(B),
        waiters(0),
        C = queue_hold(1),
        release(A),
        ?assertEqual(Socket, acquired(C)),
        release(C),
        assert_idle()
    end).

cancel_before_handoff_test() ->
    pool(1, fun() ->
        {A, Socket} = hold(),
        B = queue_hold(1),
        C = queue_hold(2),
        %% Force the check-in to arrive before the dead waiter's DOWN.
        suspended(fun() ->
            release(A),
            kill(B)
        end),
        ?assertEqual(Socket, acquired(C)),
        release(C)
    end).

cancel_during_health_check_test() ->
    pool(2, fun() ->
        {Active, Busy} = hold(),
        {Returning, Idle} = hold(),
        release(Returning),
        eventually(fun() -> idle_sockets() =:= [Idle] end),
        Pool = whereis(riakpool),
        ok = sys:suspend(Idle),
        Next = try
            Cancelled = borrow(),
            %% The pool already monitors the caller, but cannot grant a
            %% lease until this socket answers its connectivity check.
            pending_call(Idle, Pool, is_connected),
            Waiting = borrow(),
            pending_call(Pool, Waiting, check_out),
            kill(Cancelled),
            kill(Active),
            Waiting
        after
            ok = sys:resume(Idle)
        end,
        ?assertEqual(Idle, acquired(Next)),
        eventually(fun() -> not is_process_alive(Busy) end),
        {Other, Fresh} = hold(),
        ?assertNotEqual(Busy, Fresh),
        ?assertNotEqual(Idle, Fresh),
        release(Other),
        release(Next),
        eventually(fun() -> length(idle_sockets()) =:= 2 end),
        assert_idle()
    end).

pending_call(Server, Caller, Request) ->
    eventually(fun() ->
        {messages, Messages} = process_info(Server, messages),
        lists:any(fun
            ({'$gen_call', {Pid, _}, Call}) -> Pid =:= Caller andalso Call =:= Request;
            (_) -> false
        end, Messages)
    end).

killed_borrower_with_active_request_test() ->
    pool(1, fun() ->
        Parent = self(),
        A = worker(fun(S) -> gen_server:call(S, {block, Parent}, infinity) end),
        Socket = receive {outstanding, S} -> S after 1000 -> error(no_request) end,
        B = queue_hold(1),
        kill(A),
        ?assertNotEqual(Socket, acquired(B)),
        ?assertNot(is_process_alive(Socket)),
        release(B),
        assert_idle()
    end).

abnormal_callback_test() ->
    pool(1, fun() ->
        lists:foreach(fun(Class) ->
            {ok, Socket} = socket(),
            ?assertEqual({error, {Class, failed}}, riakpool:execute(fun(S) ->
                Socket = S,
                _ = gen_server:send_request(S, {block, self()}),
                receive {outstanding, S} -> ok after 1000 -> error(no_request) end,
                erlang:raise(Class, failed, [])
            end)),
            {ok, Fresh} = socket(),
            ?assertNotEqual(Socket, Fresh),
            ?assertNot(is_process_alive(Socket))
        end, [error, exit, throw])
    end).

checked_out_socket_dies_test() ->
    pool(1, fun() ->
        {A, Socket} = hold(),
        B = queue_hold(1),
        kill(Socket),
        Fresh = acquired(B),
        ?assertNotEqual(Socket, Fresh),
        release(A),
        release(B),
        ?assertEqual({ok, Fresh}, socket())
    end).

idle_socket_dies_test() ->
    pool(1, fun() ->
        {ok, Socket} = socket(),
        sync(),
        kill(Socket),
        eventually(fun() -> idle_sockets() =:= [] end),
        {ok, Next} = socket(),
        ?assertNotEqual(Socket, Next),
        ok = gen_server:call(Next, disconnect),
        {ok, Fresh} = socket(),
        ?assertNotEqual(Next, Fresh),
        ?assertNot(is_process_alive(Next))
    end).

eager_creation_failure_test() ->
    fixture(fun() ->
        riakc_pb_socket:fail_next(),
        {ok, Sup} = riakpool_sup:start_link(),
        try
            ?assertEqual({error, pool_not_started}, socket()),
            ?assertEqual(ok, riakpool:start_pool()),
            ?assertMatch({ok, _}, socket())
        after
            gen_server:stop(Sup)
        end
    end).

manual_start_and_creation_failure_test() ->
    pool(2, false, fun() ->
        ?assertEqual({error, pool_not_started}, socket()),
        riakc_pb_socket:fail_next(),
        ?assertEqual({error, connection_error}, riakpool:start_pool()),
        ?assertEqual(ok, riakpool:start_pool("localhost", 8087)),
        ?assertEqual({error, pool_already_started}, riakpool:start_pool()),
        {A, _} = hold(),
        riakc_pb_socket:fail_next(),
        ?assertEqual({error, connection_error}, socket()),
        ?assertMatch({ok, _}, socket()),
        release(A),
        ?assertEqual(2, riakpool:count())
    end).

failed_replacement_test() ->
    pool(1, fun() ->
        {A, Socket} = hold(),
        B = queue_hold(1),
        C = queue_hold(2),
        riakc_pb_socket:fail_next(),
        ok = gen_server:call(Socket, disconnect),
        release(A),
        ?assertEqual({error, connection_error}, result(B)),
        ?assertNotEqual(Socket, acquired(C)),
        release(C),
        assert_idle()
    end).

late_dead_return_test() ->
    pool(2, fun() ->
        {A, Socket} = hold(),
        {B, Other} = hold(),
        kill(Socket),
        eventually(fun() -> riakpool:count() =:= 1 end),
        {C, _} = hold(),
        D = queue_hold(1),
        release(A),
        sync(),
        ?assertEqual(2, riakpool:count()),
        release(B),
        ?assertEqual(Other, acquired(D)),
        release(C),
        release(D)
    end).

duplicate_return_test() ->
    pool(1, fun() ->
        %% Replay the exact private return message after transfer to B.
        {Socket, Return} = case gen_server:call(riakpool, check_out, infinity) of
            {ok, S} -> {S, {check_in, S}};
            {ok, S, Lease} -> {S, {check_in, S, Lease, release}}
        end,
        ok = gen_server:cast(riakpool, Return),
        {B, Socket} = hold(),
        ok = gen_server:cast(riakpool, Return),
        ok = gen_server:cast(riakpool, {check_in, Socket}),
        ?assertEqual([], idle_sockets()),
        C = queue_hold(1),
        release(B),
        ?assertEqual(Socket, acquired(C)),
        release(C),
        ?assertEqual([Socket], idle_sockets())
    end).

simultaneous_deaths_test() ->
    pool(2, fun() ->
        {Other, _} = hold(),
        lists:foreach(fun(Order) ->
            {A, Socket} = hold(),
            B = queue_hold(1),
            Pool = whereis(riakpool),
            suspended(fun() ->
                case Order of
                    socket_first -> kill(Socket), kill(A);
                    borrower_first -> kill(A), kill(Socket)
                end,
                %% Ensure even the supervisor has already removed the socket.
                eventually(fun() -> riakpool:count() =:= 1 end)
            end),
            ?assertNotEqual(Socket, acquired(B)),
            ?assertEqual(Pool, whereis(riakpool)),
            ?assertEqual(2, riakpool:count()),
            release(B)
        end, [socket_first, borrower_first, socket_first]),
        release(Other),
        assert_idle(),
        ?assertEqual(2, length(idle_sockets()))
    end).

shutdown_restart_test() ->
    pool(1, fun() ->
        Old = whereis(riakpool),
        {A, Socket} = hold(),
        B = queue_hold(1),
        ok = riakpool:stop(),
        ?assertMatch({'EXIT', {normal, _}}, result(B)),
        eventually(fun() ->
            P = whereis(riakpool),
            is_pid(P) andalso P =/= Old
        end),
        {C, Fresh} = hold(),
        ?assertNotEqual(Socket, Fresh),
        ?assertNot(is_process_alive(Socket)),
        release(A),
        D = queue_hold(1),
        release(C),
        ?assertEqual(Fresh, acquired(D)),
        release(D),
        assert_idle()
    end).

standalone_shutdown_test() ->
    fixture(fun() ->
        {ok, Sup} = riakpool_connection_sup:start_link(),
        try
            {ok, Pool} = riakpool:start_link(),
            {A, _} = hold(),
            ok = gen_server:stop(Pool),
            ?assertEqual(0, riakpool:count()),
            release(A)
        after
            gen_server:stop(Sup)
        end
    end).

standalone_crash_restart_test() ->
    fixture(fun() ->
        application:set_env(riakpool, riakpool_max_connections, 1),
        {ok, Sup} = riakpool_connection_sup:start_link(),
        try
            {ok, Old} = riakpool:start_link(),
            unlink(Old),
            {A, Socket} = hold(),
            kill(Old),
            {ok, Pool} = riakpool:start_link(),
            try
                ?assertEqual(1, riakpool:count()),
                ?assertNot(is_process_alive(Socket)),
                {B, Next} = hold(),
                release(A),
                C = queue_hold(1),
                release(B),
                ?assertEqual(Next, acquired(C)),
                release(C)
            after
                gen_server:stop(Pool)
            end
        after
            gen_server:stop(Sup)
        end
    end).

ordinary_access_during_group_test() ->
    pool(2, fun() ->
        {A, _} = hold(),
        {B, _} = hold(),
        C = queue_hold(1),
        W = worker(fun(S) -> gen_server:call(S, {write, key, <<"value">>}) end),
        waiters(2),
        R = worker(fun(S) -> gen_server:call(S, {read, key}) end),
        waiters(3),
        release(A),
        acquired(C),
        release(B),
        ?assertEqual({ok, ok}, result(W)),
        ?assertEqual({ok, <<"value">>}, result(R)),
        release(C),
        ?assertEqual(2, length(idle_sockets()))
    end).

%% Each case owns a fresh supervision tree and all its borrowers.
pool(Max, Test) ->
    pool(Max, true, Test).

pool(Max, Auto, Test) ->
    fixture(fun() ->
        application:set_env(riakpool, riakpool_max_connections, Max),
        case Auto of
            true -> ok;
            false -> application:unset_env(riakpool, riakpool_host)
        end,
        {ok, Sup} = riakpool_sup:start_link(),
        try Test() after gen_server:stop(Sup) end
    end).

fixture(Test) ->
    ets:new(riakc_pb_socket, [named_table, public]),
    application:set_env(riakpool, riakpool_host, "localhost"),
    application:set_env(riakpool, riakpool_port, 8087),
    put(workers, []),
    try Test() after
        lists:foreach(fun kill/1, erase(workers)),
        ets:delete(riakc_pb_socket)
    end.

worker(Fun) ->
    Parent = self(),
    Pid = spawn(fun() ->
        Result = try riakpool:execute(Fun) catch exit:Reason -> {'EXIT', Reason} end,
        Parent ! {result, self(), Result}
    end),
    put(workers, [Pid | get(workers)]),
    Pid.

socket() ->
    riakpool:execute(fun(S) -> S end).

borrow() ->
    Parent = self(),
    worker(fun(S) ->
        Parent ! {acquired, self(), S},
        receive release -> ok end
    end).

hold() ->
    Pid = borrow(),
    {Pid, acquired(Pid)}.

queue_hold(N) ->
    Pid = borrow(),
    waiters(N),
    Pid.

acquired(Pid) ->
    receive
        {acquired, Pid, Socket} -> Socket;
        {result, Pid, Error} -> error({checkout_failed, Error})
    after 1000 -> error({no_checkout, Pid})
    end.

release(Pid) ->
    Pid ! release,
    ?assertEqual({ok, ok}, result(Pid)).

result(Pid) ->
    receive {result, Pid, R} -> R after 1000 -> error({no_result, Pid}) end.

kill(Pid) ->
    Ref = monitor(process, Pid),
    exit(Pid, kill),
    receive {'DOWN', Ref, process, Pid, _} -> ok end.

suspended(Fun) ->
    ok = sys:suspend(riakpool),
    try Fun() after ok = sys:resume(riakpool) end.

%% Explicit state and mailbox barriers. No latency-based overlap assertions.
sync() ->
    sys:get_state(riakpool).

idle_sockets() ->
    queue:to_list(element(4, sync())).

waiters(Count) ->
    eventually(fun() -> queue:len(element(7, sync())) =:= Count end).

assert_idle() ->
    waiters(0),
    {monitors, Monitors} = process_info(whereis(riakpool), monitors),
    ?assertEqual(lists:sort([{process, P} || P <- idle_sockets()]), lists:sort(Monitors)).

eventually(Predicate) ->
    Timer = erlang:start_timer(1000, self(), deadline),
    try observe(Predicate, Timer)
    after erlang:cancel_timer(Timer)
    end.

observe(Predicate, Timer) ->
    case Predicate() of
        true -> ok;
        false ->
            receive {timeout, Timer, deadline} -> error({condition_not_met, Predicate})
            after 0 -> observe(Predicate, Timer)
            end
    end.
