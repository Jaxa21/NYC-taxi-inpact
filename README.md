# NYC Mobility & Air Quality on Microsoft Fabric

Integration of NYC taxi trips, air-quality measurements (OpenAQ, US EPA AQS, NYCCAS) and economic data (ECB USD/EUR,
World Bank US GDP) in one Fabric Lakehouse (Bronze, Silver, Gold) with a star schema in a Fabric Warehouse. 

| Path | Content |
|---|---|
| `src/nyc_fabric/` | Python package used by the notebooks (built as a wheel for the environment `env_nyc`) |
| `notebooks/` | `00` prepare run, `01` EPA and NYCCAS ingestion, `02` taxi Silver, `03` Silver views, `04` Gold views, `05` verification gate, `06` analysis, `08` maintenance |
| `config/` | `project_config.json` and reference dictionaries, uploaded to `Lakehouse_NYC/Files/config/` |
| `dataflows/` | M code of the Dataflows Gen2 for OpenAQ, ECB and World Bank |
| `pipelines/` | Definitions of `pipeline_main`, `pipeline_taxi`, `pipeline_maintenance`; workspace identifiers replaced by placeholders such as `<Lakehouse_NYC>` |
| `warehouse/` | `Warehouse_create_once.sql` (tables), `Warehouse_procedures.sql` (load procedure with optimistic locking) |
| `docs/` | Technical documentation: data dictionary, lineage, governance policies, results, requirements and deviations |

## Deployment order

1. Workspace items: Lakehouse `Lakehouse_NYC` (schemas enabled), Warehouse `Warehouse_gold`, Variable Library `vl_nyc`
   (`lakehouse_name`, `config_file`, `reference_folder`, `warehouse`).
2. Upload `config/` to `Lakehouse_NYC/Files/config/`.
3. Build the wheel (`python -m build`) and publish it in the environment `env_nyc`.
4. Import the notebooks and run `00_Prepare_Run`.
5. Create the Dataflows from `dataflows/` , refresh each once.
6. Run `03_Silver_Views` and `04_Gold_Views` with `Lakehouse_NYC` as the default Lakehouse.
7. Run `Warehouse_create_once.sql`, then blocks 1–4 of `Warehouse_procedures.sql`.
8. Create the pipelines from `pipelines/`; run `pipeline_main`, then `06_Analysis_Insights`.

## Dataflow parameters

| Dataflow | Parameter or query | Value |
|---|---|---|
| `Dataflow openaq_airquality` | `OpenAQApiKey` (Text, required)  |
| | `DateFrom` (Text) | `2019-01-01` |
| | query `Sensors` | `Lakehouse_NYC` → `config.openaq_sensors`, staging disabled |
| | destination | `bronze.sensors_raw`, append |
| `Dataflow ECB` | destination | `bronze.ecb_raw`, append |
| `Dataflow WorldBank raw` | destination | `bronze.worldbank_raw`, append |
