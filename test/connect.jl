using Sockets

@testset "Connect to running worker" begin
    # 1. Connect by (port, Base.Process) to an externally started Malt worker
    let
        worker_script = joinpath(m.src_path, "worker.jl")
        cmd = `$(Base.julia_cmd()[1]) --startup-file=no $worker_script`
        out = Pipe()
        err = Pipe()
        proc = run(pipeline(Cmd(cmd; detach=true, windows_hide=true), stdout=out, stderr=err), wait=false)
        close(out.in)
        close(err.in)
        try
            port = parse(UInt16, readline(out))
            w = m.Worker(port, proc; stdout=out, stderr=err, monitor_stdout=false, monitor_stderr=false)
            @test w.proc === proc
            @test w.proc_pid == getpid(proc)
            @test m.isrunning(w)
            @test m.remote_call_fetch(+, w, 2, 3) == 5
            @test m.remote_eval_fetch(w, :(getpid())) == getpid(proc)
            m.remote_eval_wait(w, :(println(stdout, "hello-connect"); flush(stdout)))
            @test readline(w.stdout) == "hello-connect"
            @test m.stop(w)
            @test !m.isrunning(w)
            @test_throws m.TerminatedWorkerException m.remote_call_fetch(+, w, 1, 1)
        finally
            process_running(proc) && kill(proc, Base.SIGKILL)
        end
    end

    # 2. Connect with an already-accepted/authenticated TCPSocket (serve(io))
    let
        worker_script = joinpath(m.src_path, "worker.jl")
        token = "secret-handshake-token-12345"
        boot = """
        include($(repr(worker_script)))
        port, server = Sockets.listenany(Sockets.localhost, 0)
        println(stdout, port)
        flush(stdout)
        io = Sockets.accept(server)
        line = readline(io)
        if line != $(repr(token))
            close(io)
            close(server)
            exit(42)
        end
        println(io, "OK")
        flush(io)
        close(server)
        serve(io)
        """
        cmd = `$(Base.julia_cmd()[1]) --startup-file=no -e $boot`
        out = Pipe()
        err = Pipe()
        proc = run(pipeline(Cmd(cmd; detach=true, windows_hide=true), stdout=out, stderr=err), wait=false)
        close(out.in)
        close(err.in)
        try
            port = parse(UInt16, readline(out))
            sock = Sockets.connect(Sockets.localhost, port)
            println(sock, token)
            flush(sock)
            @test readline(sock) == "OK"
            w = m.Worker(port, proc; socket=sock, stdout=out, stderr=err, monitor_stdout=false, monitor_stderr=false)
            @test w.current_socket === sock
            @test m.remote_call_fetch(+, w, 10, 32) == 42
            @test m.stop(w)
            @test !m.isrunning(w)
        finally
            process_running(proc) && kill(proc, Base.SIGKILL)
        end
    end

    # 3. Connect by (port, pid) using ExternalProcess on both a direct child and a non-child process
    if Sys.isunix()
        malt_root = dirname(dirname(pathof(m)))
        julia_exe = Base.julia_cmd()[1]
        worker_script = joinpath(m.src_path, "worker.jl")

        # 3a. Direct child started before `exec julia` (exact launch-script topology)
        let
            dir = mktempdir()
            try
                script = """
                set -eu
                $(Base.shell_escape(julia_exe)) --startup-file=no $(Base.shell_escape(worker_script)) > $(Base.shell_escape(joinpath(dir, "port"))) 2>/dev/null &
                wpid=\$!
                exec $(Base.shell_escape(julia_exe)) --startup-file=no --project=$(Base.shell_escape(malt_root)) -e '
                    import Malt as m
                    wpid = parse(Int32, ARGS[1])
                    pfile = ARGS[2]
                    t0 = time()
                    while !(isfile(pfile) && occursin("\\n", read(pfile, String)))
                        time() - t0 < 30 || error("worker did not announce port")
                        sleep(0.01)
                    end
                    port = parse(UInt16, first(readlines(pfile)))
                    w = m.Worker(port, wpid)
                    @assert w.proc isa m.ExternalProcess
                    @assert w.proc_pid == wpid
                    @assert w.stdout === nothing && w.stderr === nothing
                    @assert m.isrunning(w)
                    @assert m.remote_call_fetch(*, w, 6, 7) == 42
                    @assert m.remote_eval_fetch(w, :(getpid())) == wpid
                    @assert m.stop(w)
                    @assert !m.isrunning(w)
                    @assert w.proc.status_known
                    @assert w.proc.exitcode == 0 && w.proc.termsignal == 0
                ' "\$wpid" $(Base.shell_escape(joinpath(dir, "port")))
                """
                @test success(`sh -c $script`)
            finally
                rm(dir; recursive=true, force=true)
            end
        end

        # 3b. Non-child process (ECHILD -> uv_kill(pid, 0) fallback)
        let
            dir = mktempdir()
            wpid = Int32(0)
            try
                pfile = joinpath(dir, "port")
                pidfile = joinpath(dir, "pid")
                # Start detached worker in a short-lived sh so it is reparented and NOT a child of Julia
                launcher = """
                $(Base.shell_escape(julia_exe)) --startup-file=no $(Base.shell_escape(worker_script)) > $(Base.shell_escape(pfile)) 2>/dev/null </dev/null &
                echo \$! > $(Base.shell_escape(pidfile))
                """
                run(`sh -c $launcher`)
                t0 = time()
                while !(isfile(pfile) && occursin("\n", read(pfile, String)))
                    time() - t0 < 30 || error("detached worker did not announce port")
                    sleep(0.01)
                end
                wpid = parse(Int32, strip(read(pidfile, String)))
                port = parse(UInt16, first(readlines(pfile)))
                w = m.Worker(port, wpid)
                @test w.proc isa m.ExternalProcess
                @test !w.proc.is_child
                @test m.isrunning(w)
                @test m.remote_call_fetch(+, w, 20, 22) == 42
                @test m.stop(w)
                @test !m.isrunning(w)
                @test !w.proc.status_known
            finally
                wpid > 0 && ccall(:uv_kill, Cint, (Cint, Cint), wpid, Base.SIGKILL)
                rm(dir; recursive=true, force=true)
            end
        end

        # 3c. ExternalProcess child reaping: exit code, SIGSTOP liveness, SIGKILL termsignal
        let
            gate = tempname()
            try
                script = """
                (while [ ! -f $(Base.shell_escape(gate)) ]; do sleep 0.02; done; exit 7) &
                wpid=\$!
                exec $(Base.shell_escape(julia_exe)) --startup-file=no --project=$(Base.shell_escape(malt_root)) -e '
                    import Malt as m
                    wpid = parse(Int32, ARGS[1])
                    gate = ARGS[2]
                    p = m.ExternalProcess(wpid)
                    @assert getpid(p) == wpid
                    @assert process_running(p)
                    touch(gate)
                    wait(p)
                    @assert process_exited(p)
                    @assert !process_running(p)
                    @assert p.status_known
                    @assert p.exitcode == 7
                    @assert p.termsignal == 0
                    @assert kill(p, Base.SIGKILL) === nothing
                ' "\$wpid" $(Base.shell_escape(gate))
                """
                @test success(`sh -c $script`)
            finally
                rm(gate; force=true)
            end

            script_sig = """
            sleep 30 &
            wpid=\$!
            exec $(Base.shell_escape(julia_exe)) --startup-file=no --project=$(Base.shell_escape(malt_root)) -e '
                import Malt as m
                wpid = parse(Int32, ARGS[1])
                p = m.ExternalProcess(wpid)
                @assert process_running(p)
                sigstop = Sys.islinux() ? Cint(19) : Cint(17)
                kill(p, sigstop)
                sleep(0.1)
                @assert process_running(p)
                kill(p, Base.SIGKILL)
                wait(p)
                @assert process_exited(p)
                @assert p.status_known
                @assert p.termsignal == Base.SIGKILL
                @assert p.exitcode == 0
            ' "\$wpid"
            """
            @test success(`sh -c $script_sig`)
        end

        # 3d. ExternalProcess wait: prompt exitnotify wakeup and no first-use timer compilation
        let
            script_prompt = """
            sleep 10 &
            wpid=\$!
            exec $(Base.shell_escape(julia_exe)) --startup-file=no --project=$(Base.shell_escape(malt_root)) -e '
                import Malt as m
                wpid = parse(Int32, ARGS[1])
                p = m.ExternalProcess(wpid)
                @assert process_running(p)
                t = @async wait(p)
                sleep(0.1)
                kill(p, Base.SIGKILL)
                t0 = time()
                while process_running(p) && time() - t0 < 2.0
                    sleep(0.01)
                end
                wait(t)
                @assert time() - t0 < 0.4
                @assert process_exited(p)
                @assert p.status_known && p.termsignal == Base.SIGKILL
            ' "\$wpid"
            """
            @test success(`sh -c $script_prompt`)
        end

        if VERSION >= v"1.9"
            dir = mktempdir()
            try
                trace_file = joinpath(dir, "wait_trace.jl")
                script_trace = """
                sleep 0.8 &
                wpid=\$!
                exec $(Base.shell_escape(julia_exe)) --startup-file=no --project=$(Base.shell_escape(malt_root)) --trace-compile=$(Base.shell_escape(trace_file)) -e '
                    import Malt as m
                    wpid = parse(Int32, ARGS[1])
                    p = m.ExternalProcess(wpid)
                    @assert process_running(p)
                    wait(p)
                    @assert process_exited(p) && p.status_known && p.exitcode == 0
                ' "\$wpid"
                """
                @test success(`sh -c $script_trace`)
                trace = read(trace_file, String)
                @test !occursin("Base.Timer", trace)
                @test !occursin("_PollExternalExit", trace)
                @test !occursin("Tuple{typeof(Base.wait), Malt.ExternalProcess}", trace)
            finally
                rm(dir; recursive=true, force=true)
            end
        end
    end

    # 4. Connecting to a dead process or closed socket fails cleanly
    let
        dead = run(`$(Base.julia_cmd()[1]) --startup-file=no -e "nothing"`)
        @test_throws ErrorException m.Worker(1, dead)
        @test_throws ArgumentError m.ExternalProcess(0)
        @test_throws ArgumentError m.ExternalProcess(-5)

        worker_script = joinpath(m.src_path, "worker.jl")
        cmd = `$(Base.julia_cmd()[1]) --startup-file=no $worker_script`
        out = Pipe()
        err = Pipe()
        proc = run(pipeline(Cmd(cmd; detach=true, windows_hide=true), stdout=out, stderr=err), wait=false)
        close(out.in)
        close(err.in)
        try
            port = parse(UInt16, readline(out))
            sock = Sockets.connect(Sockets.localhost, port)
            close(sock)
            @test_throws ErrorException m.Worker(port, proc; socket=sock)
        finally
            process_running(proc) && kill(proc, Base.SIGKILL)
        end
    end
end
