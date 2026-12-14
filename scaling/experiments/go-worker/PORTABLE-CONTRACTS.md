# Portable execution contracts (P2)

Use a fresh disposable lab database for this experimental format. Existing CLR snapshots require the worker build that wrote them.

- Workflow data is plain JSON; the .NET runtime chooses its local type using the registered hub/definition/version.
- Workflow pointers use explicit persistenceKind (json/control/iterator/schedule) and eventKind (json/activity-reply/activity-result) discriminators. Untyped complex application values are JSON trees, not arbitrary CLR objects.
- Activity inputs are plain top-level JSON with __hubContext reserved for dispatch identity and portable pointer context. __hubValues is removed. Outputs and activityData are plain JSON; result is a portable execution-result object (e.g. {"proceed":true}). A local typed property is bound using the registration, not a wire type name.
- Primitive event and activity mapping use the local declared output type. Use explicit JSON or declared typed mappings for complex values. Untyped integers use the smallest applicable representation among int32, int64 and arbitrary-precision integers. Untyped fractions use binary64. Use explicit domain types or strings when fractional precision matters.
- Application JSON keys remain case-sensitive and retain their spelling. Date-like strings stay strings in untyped slots. The .NET and Go tests share examples under `testdata/`.
- No assembly name, CLR full name or module version ID is published by the new definition/activity metadata.
- This is a first portable JSON contract, not a full portable definition interpreter or final typed protobuf protocol. Activity registrations currently describe coarse JSON types, not full JSON Schema. Go-native workflows, reconnect, cross-runtime conformance and performance tests remain later phases.
