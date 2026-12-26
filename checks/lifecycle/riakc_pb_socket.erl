%% Only compiled into a disposable VM by checks/lifecycle/run.sh. Real pool,
%% supervisors and borrower processes, with explicit control of socket faults.
-module(riakc_pb_socket).
-behaviour(gen_server).

-export([start_link/2, is_connected/1, stop/1, fail_next/0]).
-export([init/1, handle_call/3, handle_cast/2]).

fail_next() ->
    ets:insert(?MODULE, {fail_next, true}).

start_link(_Host, _Port) ->
    case ets:take(?MODULE, fail_next) of
        [] -> gen_server:start_link(?MODULE, [], []);
        [_] -> {error, injected_failure}
    end.

is_connected(Pid) ->
    gen_server:call(Pid, is_connected, infinity).

stop(Pid) ->
    gen_server:stop(Pid).

init([]) ->
    {ok, connected}.

handle_call(is_connected, _, State) ->
    {reply, State =/= disconnected, State};
handle_call(disconnect, _, _) ->
    {reply, ok, disconnected};
handle_call({block, Test}, _, connected) ->
    Test ! {outstanding, self()},
    {noreply, busy};
handle_call({write, Key, Value}, _, connected) ->
    true = ets:insert(?MODULE, {Key, Value}),
    {reply, ok, connected};
handle_call({read, Key}, _, connected) ->
    {reply, ets:lookup_element(?MODULE, Key, 2), connected}.

handle_cast(_, State) ->
    {noreply, State}.
