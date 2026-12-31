# Fleet configuration policy

The owner intentionally uses File::apply_wan in app/src/settings.rs to
replace legacy tuning in memory on every host. This keeps deployed clients
and servers on a consistent WAN profile even when old TOML values differ.
For example, sessions=4 and pool=2 in a WSMux client file become 26 and 24.

Preserve this precedence. Do not flag intentional overrides as bugs or
change them to fill-only defaults. manual_tuning=true is the explicit
opt-out. Review regressions against this policy and run the WAN preset
tests on both roles. Revisit the policy if the owner requests a change.
