# 0001 · Capture application-authored events

Through v1.0.0 the relay follows one outbox per connector. An order status can change because of a migration or a payment. Only the application has enough context to choose the business event. This choice requires application changes and leaves writes without an outbox insert invisible to the relay.
