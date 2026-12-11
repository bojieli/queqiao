Reduce macOS client CPU use during routing socket traffic by sharing one
socket across providers and skipping irrelevant route notifications before
looking up the physical interface.
