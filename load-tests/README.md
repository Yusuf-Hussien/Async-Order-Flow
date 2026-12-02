# Load Tests

JMeter load test plans for OrderFlow.

## Plans

- `order-flow.jmx` — ramp from 1 to 50 orders/second over 5 minutes, then hold for 5 minutes

## Running

1. Download Apache JMeter 5.6+
2. `jmeter -n -t load-tests/order-flow.jmx -l results.jtl -e -o report/`

## Metrics to watch

- Throughput (orders/second)
- 95th percentile end-to-end time (order PENDING → CONFIRMED/REJECTED)
- Consumer lag (`kafka_consumer_fetch_manager_records_lag_max`)
- Outbox pending events (`outbox_pending_events`)
- Error rate (DLQ count, HTTP 5xx)
