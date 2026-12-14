import Sockets

# Stands in for a process that we did not start, for which there is no `Base.Process`.
struct ProcessHandle
    proc::Base.Process
end
Base.process_running(h::ProcessHandle) = process_running(h.proc)
Base.kill(h::ProcessHandle, signum=Base.SIGTERM) = kill(h.proc, signum)
Base.getpid(h::ProcessHandle) = getpid(h.proc)

@testset "Worker for a running process" begin
    # This worker says hello to whoever connects, and then serves that connection.
    script = joinpath(mktempdir(), "hello_worker.jl")
    write(script, """
        include($(repr(joinpath(m.src_path, "worker.jl"))))
        port, server = Sockets.listenany(9000)
        println(port)
        io = Sockets.accept(server)
        println(io, "hello from ", getpid())
        serve(io)
        """)

    out = Pipe()
    proc = run(pipeline(`$(Base.julia_cmd()[1]) --startup-file=no $script`; stdout=out), wait=false)
    socket = Sockets.connect(parse(UInt16, readline(out)))
    @test readline(socket) == "hello from $(getpid(proc))"

    w = m.Worker(socket, ProcessHandle(proc); stdout=out, monitor_stdout=false)
    @test m.isrunning(w)
    @test m.remote_call_fetch(getpid, w) == getpid(proc)

    m.remote_eval_wait(w, :(println("hallootjes")))
    @test readline(w.stdout) == "hallootjes"

    @test m.stop(w)
    @test !m.isrunning(w)
    @test success(proc)
end
