<p align="right">
    <img src="http://wiki.basho.com/images/riaklogo.png">
</p>

Overview
--------
riakpool is an application for maintaining a dynamic pool of protocol buffer
client connections to a riak database. It ensures that a given connection can
only be in use by one external process at a time.

Installation
------------
    $ git clone git://github.com/dweldon/riakpool.git
    $ cd riakpool
    $ make

Interface
---------
The following example gives an overview of the riakpool interface. Please see
the complete documentation by running `make doc`.

    1> application:start(riakpool).
    ok
    2> riakpool:start_pool("127.0.0.1", 8087).
    ok
    3> riakpool:execute(fun(C) -> riakc_pb_socket:ping(C) end).
    {ok,pong}
    4> riakpool_client:put(<<"groceries">>, <<"mine">>, <<"eggs">>).
    ok
    5> riakpool_client:get(<<"groceries">>, <<"mine">>).
    {ok,<<"eggs">>}
    6> riakpool_client:list_keys(<<"groceries">>).
    {ok,[<<"mine">>]}
    7> riakpool_client:delete(<<"groceries">>, <<"mine">>).
    ok
    8> riakpool:count().
    1

Note that the use of riakpool_client is completely optional - it is simply a
collection of convenience functions which call riakpool:execute/1.

Starting the Pool
-----------------
Prior to any calls to `riakpool:execute/1`, the pool must be started. This can
be accomplished in one of two ways:

1. Before the server is started, set the riakpool application environment
   variables `riakpool_host` and `riakpool_port`.
2. After the server is started, call `riakpool:start_pool/0` or
   `riakpool:start_pool/2` (see previous section).

Checkout, cancellation and recovery
-----------------------------------

Each application instance starts with one connection when initialization
succeeds. The pool grows on demand up to `riakpool_max_connections` (default
128). `riakpool:count/0` reports supervised sockets, including those in use.
At the limit, `execute/1` waits indefinitely in FIFO order. Ordinary reads,
writes and concurrent grouped reads share that queue. There are no reserved
slots. Every instance has its own limit, so plan for their combined demand.

The callback runs synchronously in the calling process. Finish every request
before returning. Keep the socket private to the callback and consume streams
to completion. A normal return signals that the borrower is finished. For
example, the OpenRiak 3.4 PB client disconnects the socket on an active GET
request timeout. The pool checks connectivity before reuse. If a callback
cannot establish completion, let it fail. A raise, throw or exit still returns
`{error, {Class, Reason}}` and the pool retires the socket.

The pool monitors each caller from queue entry through checkout. A cancelled
waiter is removed. If a borrower dies, the pool terminates the supervised
socket before releasing the slot, even if it still appears connected. Each
checkout has a unique lease, so a late or duplicate return cannot release
another caller's connection. Socket death frees a slot independently of the
borrower. If a new connection cannot be created, the waiting caller gets
`{error, connection_error}` and the next caller gets its own chance. The
caller retains responsibility for retries and for deciding whether an
interrupted operation is safe to repeat.

Stopping the application shuts down both the pool and its connection
supervisor. Waiting calls exit when their pool process terminates. Under
the normal supervision tree, `riakpool:stop/0` stops the permanent worker
and triggers a joint restart. A standalone restart also retires any surviving
children of the dedicated connection supervisor. A failed initial connection
leaves the pool uninitialized. Call `start_pool/0` or `start_pool/2` again
when the endpoint is available. Use `start_pool/2` to specify the configured
host and port. The zero-argument call uses the default endpoint.

Connection creation and connectivity checks run in the pool process.
A pending check can delay other checkouts, returns and borrower cleanup.
When it completes, the pool checks that the waiting caller is still alive
before handing off the socket.

Concurrent callers can dispatch more work than there are physical sockets.
Queued processes and their request data still consume memory. The connection
limit alone cannot bound that memory or guarantee a particular latency.

Focused checks
--------------

Run `checks/lifecycle/run.sh` with Erlang/OTP and EUnit. It compiles the pool
and a controlled socket fixture into a temporary directory and runs a fresh
VM. The checks exercise ownership, FIFO handoff, failures and restart without
contacting Riak. They verify functional behaviour and do not measure throughput.
