"""Circuit state for one provider operation, owned by the bot's event loop."""


class GatewayCircuit:
    def __init__(self, failure_limit, cooldown, recovery_successes=2):
        self.failure_limit = failure_limit
        self.cooldown = cooldown
        self.recovery_successes = recovery_successes
        self.failures = 0
        self.open_until = None
        self.generation = 0
        self.probing = False
        self.probe_successes = 0
        self.backoff = cooldown

    @property
    def degraded(self):
        return self.open_until is not None

    def blocked(self, now):
        return self.degraded and (self.probing or now < self.open_until)

    def begin(self, now):
        if self.blocked(now):
            return None
        if self.degraded:
            self.probing = True
        return self.generation

    def finish(self, lease, healthy, now):
        """Ignore pre-outage results after a newer generation opens the circuit."""
        if lease != self.generation:
            return
        if self.degraded:
            self.probing = False
            if healthy is None:
                return
            if healthy:
                self.probe_successes += 1
                if self.probe_successes >= self.recovery_successes:
                    self.open_until = None
                    self.failures = 0
                    self.backoff = self.cooldown
                else:
                    self.open_until = now + self.cooldown
                return
            self.probe_successes = 0
            self.backoff = min(max(120.0, self.cooldown), self.backoff * 2)
            self.open_until = now + self.backoff
            return
        if healthy is True:
            self.failures = 0
        elif healthy is False:
            self.failures += 1
            if self.failures >= self.failure_limit:
                self.generation += 1
                self.probe_successes = 0
                self.open_until = now + self.cooldown
