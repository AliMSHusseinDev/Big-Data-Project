# Verification report

## Launcher and Reset All, 4 December 2026

One isolated smoke test ran with PowerShell 7 on Linux. It reused the installed Python, Spark and Python base images, recovered a fixture login from the old container, and confirmed the real Streamlit Reset All button. Six project-owned Docker volumes contained old-day markers, including a sample orders database. The reset removed those volumes and recreated all six empty using local images. The fixture used SQLite for the sample orders. The production SQL Server image pull returned Forbidden. The Windows BAT and full SQL Server reset still require verification on Windows.

On Windows, extract the ZIP, copy the original private `.env`, run Start_Project.bat and keep its window open. To verify the destructive path, use a disposable business day in a project whose entire history you intend to erase. In Simulation Control confirm Reset All. Wait for Ready, then verify that Overview offers Start Simulation, End-of-Day Analysis has no days, and all three Kafka topics are empty.

## Simulation balance and routing checked on 28 November 2026

The simulator ran 20 seeded business days per scenario, each with exactly 128 orders. All queues drained. A late item took longer than its station SLA from PREPARING to READY. An affected order contained at least one late item.

| Scenario | Late items / total items | Orders with a late item / total orders |
|---|---:|---:|
| Low Traffic | 212 / 7,695 (2.8%) | 203 / 2,560 (7.9%) |
| Normal Traffic | 390 / 7,632 (5.1%) | 358 / 2,560 (14.0%) |
| Rush Hour | 687 / 7,652 (9.0%) | 617 / 2,560 (24.1%) |
| Kitchen Delay | 1,322 / 7,726 (17.1%) | 1,052 / 2,560 (41.1%) |

These are observations from seeds 0–19. New days draw their own service times. The four simulator tests and both Spark analytics tests passed, including a threshold-equality case and active and resolved alerts.

- **Kafka and NiFi** routed 8 test messages to 6 cleaned and 2 invalid outputs. Each output carried the correct raw offset, including the repeated lifecycle event. Malformed JSON and the simulator’s separate BROKEN example kept their rejection reasons. The day comparison matched all eight inputs. Two routing regression tests also caught an extra cleaned copy in an older day and a duplicated raw offset paired with a missing offset despite equal topic totals.
- **Updated split dataset** included 54 and 108 valid events. Both parts plus one rejection example went through the live broker and NiFi. The comparison showed 163 raw, 162 cleaned and 1 invalid. Spark Structured Streaming read the 162 event IDs, and its reports produced 8 completed orders, 20 ready items and 2 resolved violations.
- **Dashboard** was exercised with Streamlit AppTest, fixture database rows and a live Kafka connection. The checks covered the business-date labels, selecting a historical session, total/active/resolved cards, the queue chart units and ticks, removal of the hourly orders chart, and the routing comparison.
- **Opening controls** in a SQLite test adapter exercised the real command and worker tick functions. Opening requested one rejected example, pending replay kept its ID, the next tick did not add another, and a manual request produced a new ID. The valid event count excluded the sample.
- **Full SQL and Windows acceptance** remain open. Two pulls of the pinned SQL Server image returned Forbidden on this Linux host. The dashboard fixture test did not exercise SQL Server or the Windows launcher. The Windows checks below use the real JDBC sink and SQL-backed dashboard.

## Course requirements checked on 27 November 2026

| Requirement | Evidence from the upgraded Linux stack |
|---|---|
| Kafka concepts, architecture and uses | Handbook Member 2 traces producers, broker, controller, topics, partitions, keys, values, offsets and consumer groups through the kitchen system. It also compares ZooKeeper coordination with KRaft. |
| Kafka 2.13–4.3.2 and KRaft | The broker contained kafka_2.13-4.3.2.jar. The metadata quorum reported leader ID 1 and one voter on the controller listener. |
| Replication and retention | The topic description reported one leader, one replica and ISR 1. The effective raw topic configuration reported delete cleanup and retention.ms=604800000. Multi-broker replication and week-long expiration were not exercised. |
| Dataset and split | Two consecutive simulator-generated JSONL files contain 48 and 109 unique events. A seeded regeneration produced the same dataset. In the live test, both parts went through kitchen.raw, NiFi, and kitchen.cleaned. Spark Structured Streaming recovered all 157 distinct event IDs and reported eight completed customer orders and 17 ready items: six burgers, four drinks, three pizzas, two salads and two fried-food items. |
| Narrow and wide Spark transformations | The Spark physical plan for the two files showed Filter and Project followed by Exchange and aggregation. Spark counted 17 ready items across five categories. The production item-state and category functions also apply these transformations across event history. Three simulator tests and two Spark analytics tests passed. |
| NiFi 2.12.0 architecture and Kafka integration | The running NiFi API reported version 2.12.0. Five processors validated and ran. Repeated deployment reused the root group and its components. NiFi normalized four lifecycle messages plus two clock/final messages and rejected malformed JSON. |
| Controller Services, attributes and content | Kafka3ConnectionService, JsonTreeReader and JsonRecordSetWriter were enabled. The wire test verified canonical content, a numeric SLA and a Kafka key matching the FlowFile's message.key for item and control events. Member 3 explains NiFi versus traditional batch ETL and the record/FlowFile distinction. |
| Connections and back pressure | All seven connections reported 1,000 FlowFiles and 10 MB. In the isolated lab, the raw connection threshold was temporarily lowered to three and normalization paused. The queue stayed at three while 154 additional records were published upstream. After restoring the threshold and resuming the processor, all 157 expected dataset IDs and keys arrived on kitchen.cleaned. |
| Upgrade and recovery | Kafka 4.3.2 opened a **copy** of a populated 3.8.1 broker volume and reported cleaned end offset 10. The updated broker and NiFi restarted in the dedicated test project. Spark consumed the upgraded broker with the existing Spark 3.5.5 connector and reopened its test checkpoint without duplicate output. |

The SQL-backed sink, full dashboard results and Windows launcher retain the unrun status recorded below. These course checks exercised the Kafka, NiFi and Spark stages.

## Earlier baseline

Linux x86-64 cloud run, 24 November 2026, with Kafka 3.8.1 and NiFi 1.28.1. Docker Engine 29.9.2, Compose 2.40.3. The tested transport stack used real services in an isolated Compose project. The Windows launcher and the SQL-backed pipeline still require target-host acceptance.

| Check | Expected | Observed | Status |
|---|---|---|---|
| Compose configuration | Service dependencies, ports and volumes resolve | Production config and isolated test overlay parsed. Kafka, NiFi, Kafka UI and dashboard started. | Passed |
| Application image build | Python dependencies and Microsoft ODBC driver installed | Built kitchen-python:1. pyodbc enumerated ODBC Driver 18 for SQL Server; Streamlit 1.45.1, Plotly 6.1.2, pandas 2.2.3 and kafka-python 2.2.15 imported. | Passed |
| Spark image | Compatible Spark/Scala connector, JDBC JAR and Java runtime | Built kitchen-spark:1; real Spark Kafka query read the broker. JDBC artifact downloaded and checksum verified. | Passed |
| Broker and inspector | Three one-partition topics, online cluster | Kafka metadata returned all three topics; Kafka UI reported an online cluster with one broker and three online partitions. | Passed |
| NiFi initialization | Exactly five valid running processors and two enabled JSON services | Created flow; repeated initialization reused entities. After a service restart the isolated flow reinitialized successfully. | Passed |
| Simulator scheduling | Capacity, queue, lifecycle, varied traffic, pause, speed change and closing | Three standard-library tests passed. All four speeds exercised. A seeded rush generated queued work, drained all items and emitted one final marker. | Passed |
| Spark analytics | Three waiting and two preparing; 480 s category mean; alerts at strict SLA crossing; stable replay | Two PySpark tests passed. At 480 s elapsed with 360 s SLA the active delay was 120 s. The 360/480/600 s fixture produced two resolved violations and one item at the threshold. | Passed |
| Real Kafka → NiFi → Kafka | Normalize valid values; route malformed JSON with reason and original bytes represented as text | Latest run received 4 clean lifecycle messages (3 unique IDs), 2 control messages, and 1 rejected malformed message. Paired JSON saved in etl-example.json. | Passed |
| Broker and flow restart | Existing messages survive, clean flow accepts additional messages | Stopped and restarted Kafka and NiFi. First test's four cleaned messages plus second test's six remained readable. | Passed |
| Spark streaming and checkpoint | Separate micro-batches recover correct item state; restart reads no duplicate offsets | A real Kafka Structured Streaming query consumed 10 cleaned messages at one offset per batch, wrote a test-only Parquet history, computed 120 s prep, one completed item and one violation per session. Reopening the checkpoint left 10 records. | Passed |
| Dashboard HTTP and unavailable state | Valid Streamlit health response; clear error on missing database | HTTP health returned ok. Streamlit AppTest opened the real app with SQL unavailable and observed the database error message with no uncaught exception. | Passed |
| SQL Server image / full Compose start | Pull CU18 layers and start SQL Developer | Manifest resolved; Microsoft's redirect to centralus.data.mcr.microsoft.com received a cloud network denial. Both image pull and full launch failed before SQL startup. | Blocked |
| SQL schema, JDBC write/replay, ODBC login and full worker | Real SQL persistence; active then resolved alert; only finish after final events commit | SQL service prerequisite blocked. Production JDBC sink, worker transactions and completion barrier still require live acceptance. | Unrun |
| SQL-backed charts, history, restart and UI controls | Two durable days; all pages render actual results | Dedicated real-stack suite provided. Requires the SQL image. | Unrun |
| Windows BAT, Docker Desktop browser launch, SSMS login | One click twice, endpoints verified, inspect real tables | Linux cloud machine only. | Unrun |
| Student documentation | Six member sections, actual source listings and authentic screenshots | Generated A4 PDF, checked extracted text, member headings and rendered sample pages. NiFi, Kafka UI and Spark screenshots came from the running local services. | Passed |

## Cloud settings retry

On 24 November the saved configuration contained `centralus.data.mcr.microsoft.com`. The running instance reported enforced revision 1 with that host absent. A normal Docker pull and an escalated retry each failed after six attempts with `Forbidden`; the HTTPS proxy also returned 403 for the layer host. SQL initialization, JDBC writes, database-backed dashboard values, controls, historical sessions and full-stack restart remain unverified. The acceptance suite now rejects Streamlit error panels and compares rendered order and completed-item counts with the SQL rows for the completed day.

## Reproduce the independent checks

From the repository root in Bash, on a Docker host:

```sh
python3 scripts/configure.py
docker compose config --quiet
docker compose build
python3 -m unittest discover -s tests -p test_simulation.py -v
docker compose run --rm --no-deps spark /opt/spark/bin/spark-submit /app/tests/test_analytics.py

wire() { docker compose -p kitchen-wire -f docker-compose.yml -f tests/isolated.yml "$@"; }
wire up -d flow
wire wait flow
wire run --rm --no-deps flow
wire run --rm --no-deps dashboard python -m tests.wire
wire run --rm --no-deps dashboard python -m unittest discover -s tests -p test_routing.py -v
wire stop kafka nifi
wire up -d flow
wire wait flow
wire run --rm --no-deps dashboard python -m tests.wire
wire run --rm --no-deps spark /opt/spark/bin/spark-submit /app/tests/stream_probe.py
wire stop
```

Each wire test creates a different session. The historical message count depends on how many fixtures have previously run; the probe asserts the per-session result and the unchanged checkpoint count. Its test sink allows the live transport and Spark calculations to be tested independently of SQL Server.

For this managed cloud builder, the following equivalent builds use the host's trusted public CA bundle during downloads:

```sh
docker build --secret id=build_ca,src=/etc/ssl/certs/ca-certificates.crt -t kitchen-python:1 .
docker build --secret id=build_ca,src=/etc/ssl/certs/ca-certificates.crt -f spark/Dockerfile -t kitchen-spark:1 .
```

## Finish acceptance on Windows

1. Enable Docker Desktop Linux containers and run Start_Project.bat. Confirm all reported endpoints are accessible and the simulator opens in Ready. Run it a second time and verify the same five NiFi processors.
2. In PowerShell from the project root, run `powershell -ExecutionPolicy Bypass -File scripts/test-stack.ps1`. This creates kitchen-e2e with independent named volumes. It runs functional readiness checks, a controlled active alert, Spark restart, replay across triggers, completion, UI rendering, a new session and SQL persistence after a full restart. Stop the demonstration stack first if RAM is constrained.
3. Start the demonstration stack again if needed. Follow the README live demonstration, verify controls through the browser, close and reopen the tab while running, and check the stored rows from SSMS. Record observed results on the target host.
