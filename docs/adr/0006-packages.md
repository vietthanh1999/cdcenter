# 0006 · Keep application logic independent of adapters

The CLI translates flags into application calls. Startup coordinates configuration and logging without depending on Cobra or global process state. This lets tests exercise startup without a subprocess. Keep concrete dependencies until a consumer needs a narrow interface. Introduce PostgreSQL and Kafka adapters when they have behavior to own.
