# Portable execution contracts (P2)

Breaking experimental format. Reset the lab database before running this branch. No migration or fallback for CLR snapshots.

- Workflow data is plain JSON; the .NET runtime chooses its local type using the registered hub/definition/version.
- Workflow pointers use explicit persistenceKind (json/control/iterator/schedule) and eventKind (json/activity-reply/activity-result) discriminators. Untyped complex application values are JSON trees, not arbitrary CLR objects.
- Activity inputs are plain top-level JSON with __hubContext reserved for dispatch identity and portable pointer context. __hubValues is removed. Outputs and activityData are plain JSON; result is a portable execution-result object (e.g. {"proceed":true}). A local typed property is bound using the registration, not a wire type name.
- Primitive event/activity mapping uses the local declared output type. Arbitrary object casts in application code must be replaced with explicit JSON or declared typed mappings. Integer values in untyped slots normalize to int32 or int64; numeric precision, enums and custom persistence state require explicit domain contracts.
- No assembly name, CLR full name or module version ID is published by the new definition/activity metadata.
- This is a first portable JSON contract, not a full portable definition interpreter or final typed protobuf protocol. Activity registrations currently describe coarse JSON types, not full JSON Schema. Go-native workflows, reconnect, cross-runtime conformance and performance tests remain later phases.
