%% -------------------------------------------------------------------
%%
%% riakpool
%%
%% A bounded, elastic pool of Riak Protocol Buffers client connections.
%%
%% Pool behaviour:
%%
%% 1. Reuse an available connection whenever possible.
%%
%% 2. If all connections are busy and the pool is below the configured
%%    maximum, create another connection.
%%
%% 3. If all connections are busy and the maximum has been reached,
%%    queue the requesting process until a connection is returned.
%%
%% 4. Return a connection only after normal callback completion.
%%    Retire it if the borrower dies or its callback raises, exits or throws.
%%
%% 5. Dead or disconnected connections are discarded rather than
%%    returned to the available queue.
%%
%% The pool therefore grows according to concurrent demand, but never
%% exceeds riakpool_max_connections.
%%
%% Configuration example:
%%
%%     config :riakpool,
%%       riakpool_host: ~c"127.0.0.1",
%%       riakpool_port: 8087,
%%       riakpool_max_connections: 128
%%
%% Prior to calls to execute/1, the pool must be started either:
%%
%% 1. Through the riakpool application environment, or
%%
%% 2. By calling start_pool/0 or start_pool/2 after the application
%%    has started.
%%
%% -------------------------------------------------------------------

-module(riakpool).

-behaviour(gen_server).

%% -------------------------------------------------------------------
%% Public API
%% -------------------------------------------------------------------

-export([
    count/0,
    execute/1,
    start_link/0,
    start_pool/0,
    start_pool/2,
    stop/0
]).

%% -------------------------------------------------------------------
%% gen_server callbacks
%% -------------------------------------------------------------------

-export([
    init/1,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    terminate/2,
    code_change/3
]).


%% -------------------------------------------------------------------
%% Constants
%% -------------------------------------------------------------------

-define(DEFAULT_HOST, "127.0.0.1").
-define(DEFAULT_PORT, 8087).

%% Conservative default.
%%
%% This is PER APPLICATION INSTANCE, not cluster-wide.
-define(DEFAULT_MAX_CONNECTIONS, 128).


%% -------------------------------------------------------------------
%% Types
%% -------------------------------------------------------------------

-type host() :: string() | atom().

%% -------------------------------------------------------------------
%% State
%% -------------------------------------------------------------------

-record(state, {
    host :: host(),

    port :: non_neg_integer(),

    %% Connections currently available for checkout.
    %%
    %% Checked-out connections are deliberately NOT in this queue.
    available = queue:new() :: queue:queue(),

    %% Both idle and checked-out sockets count against the limit.
    connections = #{} :: #{pid() => reference()},

    max_connections = ?DEFAULT_MAX_CONNECTIONS :: pos_integer(),

    %% The caller monitor becomes a unique lease on assignment.
    waiters = queue:new() :: queue:queue({gen_server:from(), reference()}),
    leases = #{} :: #{reference() => pid()}
}).


%% ===================================================================
%% Public API
%% ===================================================================

%% -------------------------------------------------------------------
%% count/0
%% -------------------------------------------------------------------

%% @doc
%% Returns the number of active Riak PB connection processes currently
%% supervised by riakpool_connection_sup.
%%
%% This includes both available and checked-out connections.
-spec count() -> non_neg_integer().
count() ->
    Props =
        supervisor:count_children(
            riakpool_connection_sup
        ),

    case proplists:get_value(active, Props) of

        N when is_integer(N) ->
            N;

        undefined ->
            0
    end.


%% -------------------------------------------------------------------
%% execute/1
%% -------------------------------------------------------------------

%% @doc
%% Checks out one connection and executes Fun(Pid) in the caller.
%% Complete all work on the socket before returning from Fun.
%%
%% If all connections are busy and the maximum pool size has been
%% reached, this call waits until a connection becomes available.
%%
%% Example:
%%
%%     riakpool:execute(
%%         fun(Pid) ->
%%             riakc_pb_socket:ping(Pid)
%%         end
%%     ).
%%
%%     {ok, pong}
%%
-spec execute(fun((pid()) -> Value)) ->
    {ok, Value} |
    {error, term()}.
execute(Fun)
        when is_function(Fun, 1) ->

    case gen_server:call(
        ?MODULE,
        check_out,
        infinity
    ) of

        {ok, Pid, Lease} ->
            try Fun(Pid) of
                Value ->
                    gen_server:cast(?MODULE, {check_in, Pid, Lease, release}),
                    {ok, Value}
            catch
                Class:Reason ->
                    gen_server:cast(?MODULE, {check_in, Pid, Lease, retire}),
                    {error, {Class, Reason}}
            end;

        {error, Reason} ->
            {error, Reason}
    end.


%% -------------------------------------------------------------------
%% start_link/0
%% -------------------------------------------------------------------

-spec start_link() ->
    {ok, pid()} |
    {error, term()}.
start_link() ->
    gen_server:start_link(
        {local, ?MODULE},
        ?MODULE,
        [],
        []
    ).


%% -------------------------------------------------------------------
%% start_pool/0
%% -------------------------------------------------------------------

%% @doc
%% Starts a Riak pool using the default endpoint.
-spec start_pool() ->
    ok |
    {error, term()}.
start_pool() ->
    start_pool(
        ?DEFAULT_HOST,
        ?DEFAULT_PORT
    ).


%% -------------------------------------------------------------------
%% start_pool/2
%% -------------------------------------------------------------------

%% @doc
%% Starts the pool using Host and Port.
%%
%% The maximum connection count is read from:
%%
%%     riakpool_max_connections
%%
-spec start_pool(
    host(),
    non_neg_integer()
) ->
    ok |
    {error, term()}.
start_pool(Host, Port)
        when is_integer(Port),
             Port > 0 ->

    gen_server:call(
        ?MODULE,
        {start_pool, Host, Port},
        infinity
    ).


%% -------------------------------------------------------------------
%% stop/0
%% -------------------------------------------------------------------

-spec stop() -> ok.
stop() ->
    gen_server:cast(
        ?MODULE,
        stop
    ).


%% ===================================================================
%% gen_server callbacks
%% ===================================================================

%% -------------------------------------------------------------------
%% init/1
%% -------------------------------------------------------------------

%% @hidden
init([]) ->
    process_flag(
        trap_exit,
        true
    ),

    %% The normal one_for_all restart has a fresh connection supervisor.
    %% After a standalone kill, any surviving sockets have lost their leases.
    stop_connections(),

    MaxConnections =
        configured_max_connections(),

    case [
        application:get_env(
            riakpool,
            riakpool_host
        ),

        application:get_env(
            riakpool,
            riakpool_port
        )
    ] of

        [
            {ok, Host},
            {ok, Port}
        ]
        when is_integer(Port),
             Port > 0 ->

            case new_state(
                Host,
                Port,
                MaxConnections
            ) of

                State = #state{} ->
                    {ok, State};

                undefined ->
                    {ok, undefined}
            end;

        _ ->
            {ok, undefined}
    end.


%% -------------------------------------------------------------------
%% handle_call/3
%% -------------------------------------------------------------------

%% Start an uninitialized pool.
handle_call(
    {start_pool, Host, Port},
    _From,
    undefined
) ->
    MaxConnections =
        configured_max_connections(),

    case new_state(
        Host,
        Port,
        MaxConnections
    ) of

        State = #state{} ->
            {
                reply,
                ok,
                State
            };

        undefined ->
            {
                reply,
                {error, connection_error},
                undefined
            }
    end;


%% Pool already started.
handle_call(
    {start_pool, _Host, _Port},
    _From,
    State = #state{}
) ->
    {
        reply,
        {error, pool_already_started},
        State
    };


%% No usable pool exists.
handle_call(
    check_out,
    _From,
    undefined
) ->
    {
        reply,
        {error, pool_not_started},
        undefined
    };


%% Monitor before entering the FIFO, including during socket creation.
handle_call(check_out, {Caller, _} = From, State = #state{waiters = Waiters}) ->
    Lease = monitor(process, Caller),
    Waiting = queue:in({From, Lease}, Waiters),
    {noreply, serve(State#state{waiters = Waiting})};


%% Unknown synchronous calls.
handle_call(
    _Request,
    _From,
    State
) ->
    {
        reply,
        {error, unsupported_request},
        State
    }.


%% -------------------------------------------------------------------
%% handle_cast/2
%% -------------------------------------------------------------------

%% A stale or duplicate return must not release a later borrower's socket.
handle_cast({check_in, Pid, Lease, Action}, State = #state{leases = Leases})
        when map_get(Lease, Leases) =:= Pid ->
    demonitor(Lease, [flush]),
    Free = State#state{leases = maps:remove(Lease, Leases)},
    Next = case Action =:= release andalso connection_usable(Pid) of
        true -> return_connection(Pid, Free);
        false -> retire(Pid, Free)
    end,
    {noreply, serve(Next)};


handle_cast(
    stop,
    State
) ->
    {
        stop,
        normal,
        State
    };


handle_cast(
    _Message,
    State
) ->
    {
        noreply,
        State
    }.


%% -------------------------------------------------------------------
%% handle_info/2
%% -------------------------------------------------------------------

%% The socket went away first. A late check-in or borrower DOWN can no
%% longer affect the replacement. Do not wait for a blocked callback.
handle_info({'DOWN', Ref, process, Pid, _},
            State = #state{connections = Connections, available = Idle, leases = Leases})
        when map_get(Pid, Connections) =:= Ref ->
    Remaining = maps:filter(fun(Lease, Socket) ->
        case Socket =:= Pid of
            true -> demonitor(Lease, [flush]), false;
            false -> true
        end
    end, Leases),
    Next = State#state{
        connections = maps:remove(Pid, Connections),
        available = queue:delete(Pid, Idle),
        leases = Remaining
    },
    {noreply, serve(Next)};

%% The borrower went away first. A connected socket may still have an
%% outstanding PB request. Retire it before assigning this slot again.
handle_info({'DOWN', Lease, process, _, _}, State = #state{leases = Leases})
        when is_map_key(Lease, Leases) ->
    {Pid, Remaining} = maps:take(Lease, Leases),
    {noreply, serve(retire(Pid, State#state{leases = Remaining}))};

%% The caller died while waiting. Keep the other callers in arrival order.
handle_info({'DOWN', Ref, process, _, _}, State = #state{waiters = Waiters}) ->
    Waiting = queue:filter(fun({_, Lease}) -> Lease =/= Ref end, Waiters),
    {noreply, State#state{waiters = Waiting}};

handle_info(_Info, State) ->
    {noreply, State}.


%% -------------------------------------------------------------------
%% terminate/2
%% -------------------------------------------------------------------

terminate(_Reason, undefined) ->
    ok;
terminate(_Reason, #state{}) ->
    stop_connections().

%% Only this registered pool owns children of its dedicated supervisor.
-spec stop_connections() -> ok.
stop_connections() ->
    case whereis(riakpool_connection_sup) of
        undefined -> ok;
        Sup ->
            lists:foreach(fun({_, Pid, _, _}) ->
                ok = supervisor:terminate_child(Sup, Pid)
            end, supervisor:which_children(Sup))
    end.


%% -------------------------------------------------------------------
%% code_change/3
%% -------------------------------------------------------------------

code_change(
    _OldVersion,
    State,
    _Extra
) ->
    {
        ok,
        State
    }.


%% ===================================================================
%% Pool initialization
%% ===================================================================

%% -------------------------------------------------------------------
%% configured_max_connections/0
%% -------------------------------------------------------------------

-spec configured_max_connections() ->
    pos_integer().
configured_max_connections() ->
    case application:get_env(
        riakpool,
        riakpool_max_connections
    ) of

        {ok, Max}
        when is_integer(Max),
             Max > 0 ->
            Max;

        _ ->
            ?DEFAULT_MAX_CONNECTIONS
    end.


%% -------------------------------------------------------------------
%% new_state/3
%% -------------------------------------------------------------------

%% @doc
%% Creates the initial pool with one Riak PB connection.
%%
%% The maximum connection count is enforced per application instance.
-spec new_state(
    host(),
    non_neg_integer(),
    pos_integer()
) ->
    #state{} |
    undefined.
new_state(Host, Port, MaxConnections) ->
    State = #state{host = Host, port = Port, max_connections = MaxConnections},
    case open(State) of
        {ok, Pid, Next} -> enqueue(Pid, Next);
        error -> undefined
    end.


%% ===================================================================
%% Checkout and return
%% ===================================================================

%% The same FIFO serves immediate checkout, check-in and socket failure.
%% Never leave a waiter asleep after a failed replacement with a free slot
%% and no future event to wake it.
-spec serve(#state{}) -> #state{}.
serve(State = #state{waiters = Waiters, available = Idle,
                     connections = Connections, max_connections = Max}) ->
    Full = queue:is_empty(Idle) andalso map_size(Connections) >= Max,
    case Full orelse queue:is_empty(Waiters) of
        true ->
            State;
        false ->
            {{value, {From, Lease}}, Rest} = queue:out(Waiters),
            serve(checkout(From, Lease, State#state{waiters = Rest}))
    end.

-spec checkout(gen_server:from(), reference(), #state{}) -> #state{}.
checkout({Caller, _} = From, Lease, State) ->
    case is_process_alive(Caller) of
        false ->
            demonitor(Lease, [flush]),
            State;
        true ->
            case take_connection(State) of
                {ok, Pid, Next} ->
                    handoff(From, Lease, Pid, Next);
                {error, Next} ->
                    demonitor(Lease, [flush]),
                    gen_server:reply(From, {error, connection_error}),
                    Next
            end
    end.

-spec handoff(gen_server:from(), reference(), pid(), #state{}) -> #state{}.
handoff({Caller, _} = From, Lease, Pid, State = #state{leases = Leases}) ->
    %% Creation or the health check may have blocked. A death after this
    %% check is handled by the same monitor, now attached to the lease.
    case is_process_alive(Caller) of
        true ->
            gen_server:reply(From, {ok, Pid, Lease}),
            State#state{leases = Leases#{Lease => Pid}};
        false ->
            demonitor(Lease, [flush]),
            enqueue(Pid, State)
    end.

%% Transfer a just-validated socket directly to the oldest caller.
-spec return_connection(pid(), #state{}) -> #state{}.
return_connection(Pid, State = #state{waiters = Waiters}) ->
    case queue:out(Waiters) of
        {empty, _} -> enqueue(Pid, State);
        {{value, {From, Lease}}, Rest} ->
            handoff(From, Lease, Pid, State#state{waiters = Rest})
    end.

-spec enqueue(pid(), #state{}) -> #state{}.
enqueue(Pid, State = #state{available = Idle}) ->
    State#state{available = queue:in(Pid, Idle)}.

-spec take_connection(#state{}) -> {ok, pid(), #state{}} | {error, #state{}}.
take_connection(State = #state{available = Idle}) ->
    case queue:out(Idle) of
        {{value, Pid}, Rest} ->
            Next = State#state{available = Rest},
            case connection_usable(Pid) of
                true -> {ok, Pid, Next};
                false -> take_connection(retire(Pid, Next))
            end;
        {empty, _} ->
            case open(State) of
                error -> {error, State};
                Result -> Result
            end
    end.

-spec open(#state{}) -> {ok, pid(), #state{}} | error.
open(State = #state{host = Host, port = Port, connections = Connections}) ->
    case new_connection(Host, Port) of
        {ok, Pid} ->
            Tracked = Connections#{Pid => monitor(process, Pid)},
            {ok, Pid, State#state{connections = Tracked}};
        error ->
            error
    end.

%% Only called once the socket has been removed from its queue or lease.
%% Temporary children use brutal_kill. Wait for termination before freeing
%% capacity and flush any concurrent socket DOWN to account for it once.
-spec retire(pid(), #state{}) -> #state{}.
retire(Pid, State = #state{connections = Connections}) ->
    ok = supervisor:terminate_child(riakpool_connection_sup, Pid),
    {Ref, Remaining} = maps:take(Pid, Connections),
    demonitor(Ref, [flush]),
    State#state{connections = Remaining}.


%% ===================================================================
%% Connection creation / validation
%% ===================================================================

%% -------------------------------------------------------------------
%% new_connection/2
%% -------------------------------------------------------------------

-spec new_connection(
    host(),
    non_neg_integer()
) ->
    {ok, pid()} |
    error.
new_connection(
    Host,
    Port
) ->
    case supervisor:start_child(
        riakpool_connection_sup,
        [
            Host,
            Port
        ]
    ) of

        {ok, Pid}
        when is_pid(Pid) ->
            {ok, Pid};


        {ok, Pid, _Info}
        when is_pid(Pid) ->
            {ok, Pid};


        _ ->
            error
    end.


%% -------------------------------------------------------------------
%% connection_usable/1
%% -------------------------------------------------------------------

-spec connection_usable(pid()) ->
    boolean().
connection_usable(Pid)
        when is_pid(Pid) ->

    case is_process_alive(Pid) of

        false ->
            false;


        true ->
            try
                case riakc_pb_socket:is_connected(
                    Pid
                ) of

                    true ->
                        true;

                    _ ->
                        false
                end

            catch
                _:_ ->
                    false
            end
    end.
