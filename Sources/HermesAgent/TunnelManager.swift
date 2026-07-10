import Foundation

enum TunnelStatus {
    case connecting
    case connected
    case disconnected
}

class TunnelManager {
    private var process: Process?
    private let user: String
    private let host: String
    private let localPort: Int
    private let remoteHost: String
    private let remotePort: Int

    var onStatusChange: ((TunnelStatus) -> Void)?
    private(set) var status: TunnelStatus = .connecting
    private var monitorTimer: Timer?

    init(user: String, host: String, localPort: Int, remoteHost: String, remotePort: Int) {
        self.user = user
        self.host = host
        self.localPort = localPort
        self.remoteHost = remoteHost
        self.remotePort = remotePort
    }

    func start(onReady: @escaping () -> Void) {
        setStatus(.connecting)
        let p = Process()
        p.executableURL = URL(fileURLWithPath: "/usr/bin/ssh")
        p.arguments = [
            "-N",
            "-o", "StrictHostKeyChecking=accept-new",
            "-o", "ExitOnForwardFailure=yes",
            "-o", "ServerAliveInterval=30",
            "-o", "ServerAliveCountMax=3",
            "-L", "\(localPort):\(remoteHost):\(remotePort)",
            "\(user)@\(host)",
        ]

        let pipe = Pipe()
        p.standardError = pipe

        // Detect if process dies unexpectedly
        p.terminationHandler = { [weak self] process in
            guard let self = self else { return }
            if process.terminationReason == .exit && process.terminationStatus != 0 {
                DispatchQueue.main.async {
                    self.setStatus(.disconnected)
                }
            }
        }

        do {
            try p.run()
            self.process = p
            print("SSH tunnel started (pid \(p.processIdentifier))")
        } catch {
            print("Failed to start SSH: \(error)")
            setStatus(.disconnected)
            onReady()
            return
        }

        DispatchQueue.global().async { [weak self] in
            guard let self = self else { return }
            let connected = self.waitForPortForward(timeout: 5.0, interval: 0.5)
            DispatchQueue.main.async {
                if connected {
                    self.setStatus(.connected)
                    self.startMonitoring()
                } else {
                    self.setStatus(.disconnected)
                }
                onReady()
            }
        }
    }

    /// Stop the SSH process and invoke `completion` only after it has released
    /// its local forwarding socket. Starting a replacement immediately after
    /// `terminate()` can race: the old process still owns the port, the new
    /// process exits under ExitOnForwardFailure, and a probe can briefly pass
    /// through the old tunnel. That produces a false connected state followed
    /// by an apparently spontaneous disconnect.
    func stop(completion: @escaping () -> Void = {}) {
        monitorTimer?.invalidate()
        monitorTimer = nil
        guard let p = process else {
            completion()
            return
        }
        process = nil
        guard p.isRunning else {
            completion()
            return
        }

        let pid = p.processIdentifier
        p.terminate()
        DispatchQueue.global().async {
            let gracefulDeadline = Date().addingTimeInterval(1.0)
            while p.isRunning && Date() < gracefulDeadline {
                Thread.sleep(forTimeInterval: 0.05)
            }
            if p.isRunning {
                kill(pid, SIGKILL)
                let forcedDeadline = Date().addingTimeInterval(0.5)
                while p.isRunning && Date() < forcedDeadline {
                    Thread.sleep(forTimeInterval: 0.05)
                }
            }
            DispatchQueue.main.async(execute: completion)
        }
    }

    private func startMonitoring() {
        monitorTimer?.invalidate()
        monitorTimer = Timer.scheduledTimer(withTimeInterval: 10.0, repeats: true) {
            [weak self] _ in
            guard let self = self, let p = self.process else { return }
            if !p.isRunning {
                self.setStatus(.disconnected)
                self.monitorTimer?.invalidate()
            }
        }
    }

    private func waitForPortForward(timeout: TimeInterval = 8.0, interval: TimeInterval = 0.5)
        -> Bool
    {
        // A local TCP connect only proves ssh is holding the port — ssh always
        // accepts immediately, even when the far end of the forward is broken
        // (e.g. the remote service isn't running, or localhost-on-remote
        // resolves to an address nothing is bound to). An HTTP round-trip is
        // what actually tells us the tunnel is usable.
        let deadline = Date().addingTimeInterval(timeout)
        while Date() < deadline {
            if process?.isRunning != true {
                return false
            }
            if httpProbeSucceeds(port: localPort, timeout: 1.5) {
                return true
            }
            Thread.sleep(forTimeInterval: interval)
        }
        return false
    }

    private func httpProbeSucceeds(port: Int, timeout: TimeInterval) -> Bool {
        guard let url = URL(string: "http://127.0.0.1:\(port)/") else { return false }
        var request = URLRequest(url: url, timeoutInterval: timeout)
        request.httpMethod = "GET"

        let semaphore = DispatchSemaphore(value: 0)
        var reachable = false
        let task = URLSession.shared.dataTask(with: request) { _, response, _ in
            // Any HTTP response (including 4xx/5xx) means the tunnel delivered
            // bytes end-to-end — that's what we're verifying here.
            if response is HTTPURLResponse { reachable = true }
            semaphore.signal()
        }
        task.resume()
        if semaphore.wait(timeout: .now() + timeout + 0.5) == .timedOut {
            task.cancel()
            return false
        }
        return reachable
    }

    private func setStatus(_ newStatus: TunnelStatus) {
        status = newStatus
        onStatusChange?(newStatus)
    }
}
