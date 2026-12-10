```text
.
  |-requirements.txt
  |-config
  |  |-contracts.csv
  |  |-penalty_tiers.csv
  |-Makefile
  |-claude
  |  |-auditoria_M1_plano_M2.md
  |  |-README.md
  |  |-prompt_openbot_m3_fase2.md
  |  |-auditoria_M2_instrucoes_M3.md
  |  |-M2_instrucoes_silver.md
  |  |-M2_1_reauditoria_e_plano_M3.md
  |-tests
  |  |-test_reader.py
  |  |-test_dedup.py
  |  |-test_silver_job.py
  |  |-conftest.py
  |  |-test_generator.py
  |  |-test_sql_assets.py
  |  |-test_sql_generation.py
  |  |-test_gold_job.py
  |  |-__pycache__
  |  |  |-test_rules.cpython-313-pytest-9.2.0.pyc
  |  |  |-test_dedup.cpython-313.pyc
  |  |  |-test_sql_assets.cpython-313-pytest-9.2.0.pyc
  |  |  |-test_silver_job.cpython-313-pytest-9.2.0.pyc
  |  |  |-test_sqlserver_integration.cpython-313.pyc
  |  |  |-test_reader.cpython-313.pyc
  |  |  |-conftest.cpython-313-pytest-9.2.0.pyc
  |  |  |-test_sqlserver_integration.cpython-313-pytest-9.2.0.pyc
  |  |  |-test_silver_job.cpython-313.pyc
  |  |  |-test_reader.cpython-313-pytest-9.2.0.pyc
  |  |  |-test_episodes.cpython-313-pytest-9.2.0.pyc
  |  |  |-conftest.cpython-313.pyc
  |  |  |-test_sql_generation.cpython-313-pytest-9.2.0.pyc
  |  |  |-test_dedup.cpython-313-pytest-9.2.0.pyc
  |  |  |-test_episodes.cpython-313.pyc
  |  |  |-test_load_orchestration.cpython-313.pyc
  |  |  |-test_load_orchestration.cpython-313-pytest-9.2.0.pyc
  |  |  |-test_generator.cpython-313-pytest-9.1.1.pyc
  |  |  |-test_penalties.cpython-313.pyc
  |  |  |-test_sql_assets.cpython-313.pyc
  |  |  |-test_gold_job.cpython-313.pyc
  |  |  |-test_gold_job.cpython-313-pytest-9.2.0.pyc
  |  |  |-test_penalties.cpython-313-pytest-9.2.0.pyc
  |  |  |-test_generator.cpython-313.pyc
  |  |  |-test_generator.cpython-313-pytest-9.2.0.pyc
  |  |  |-test_rules.cpython-313.pyc
  |  |  |-test_sql_generation.cpython-313.pyc
  |  |-test_load_orchestration.py
  |  |-test_episodes.py
  |  |-test_penalties.py
  |  |-test_sqlserver_integration.py
  |  |-test_rules.py
  |-docs
  |-checkpoint.md
  |-README.md
  |-dashboard
  |-estrutura.md
  |-docker-compose.yml
  |-data
  |  |-bronze
  |  |  |-fact_incident.csv
  |  |  |-dim_device.csv
  |  |  |-fact_telemetry_hourly.csv
  |  |  |-_manifest.json
  |  |  |-dim_site.csv
  |  |-silver
  |  |  |-dim_site
  |  |  |  |-part-00001-50b86ae9-f7dd-47a4-b325-d9f81adbbc53-c000.snappy.parquet
  |  |  |  |-part-00000-7e0b81f6-e2de-45a2-af08-d06d18dbbd6c-c000.snappy.parquet
  |  |  |  |-part-00003-1882371b-0fe7-44b4-a761-1e867a78debe-c000.snappy.parquet
  |  |  |  |-_delta_log
  |  |  |  |-part-00002-bbc199cf-b50f-4a39-9f8c-252ba6da98e6-c000.snappy.parquet
  |  |  |-quarantine
  |  |  |  |-dim_site
  |  |  |  |-dim_device
  |  |  |  |-fact_incident
  |  |  |  |-fact_telemetry_hourly
  |  |  |-dim_device
  |  |  |  |-_delta_log
  |  |  |  |-part-00001-9166d2f5-948d-4292-9c6c-2b24e4243cb0-c000.snappy.parquet
  |  |  |  |-part-00002-21f96ec6-d5ac-4f73-8561-480b7e81e7f3-c000.snappy.parquet
  |  |  |  |-part-00000-012f3bb6-db40-4aeb-91ff-90d91b09833e-c000.snappy.parquet
  |  |  |  |-part-00003-1ee0e85e-5665-4d03-8bbb-7a7399187e2c-c000.snappy.parquet
  |  |  |-_dq_runs
  |  |  |  |-part-00001-2d71c9fd-5a38-424b-9404-26499aa46fbd-c000.snappy.parquet
  |  |  |  |-_delta_log
  |  |  |  |-part-00000-58689550-5a3c-4124-96e3-62d76b33649e-c000.snappy.parquet
  |  |  |-fact_incident
  |  |  |  |-_delta_log
  |  |  |  |-part-00000-e30b70da-434b-49d5-87f2-9d02d0fc6a57-c000.snappy.parquet
  |  |  |-fact_telemetry_hourly
  |  |  |  |-event_date=2026-11-26
  |  |  |  |-event_date=2026-12-01
  |  |  |  |-event_date=2026-11-19
  |  |  |  |-event_date=2026-12-06
  |  |  |  |-event_date=2026-11-21
  |  |  |  |-event_date=2026-11-17
  |  |  |  |-event_date=2026-11-28
  |  |  |  |-event_date=2026-11-10
  |  |  |  |-event_date=2026-12-08
  |  |  |  |-event_date=2026-11-11
  |  |  |  |-event_date=2026-11-16
  |  |  |  |-event_date=2026-11-29
  |  |  |  |-event_date=2026-11-20
  |  |  |  |-event_date=2026-12-07
  |  |  |  |-event_date=2026-11-27
  |  |  |  |-event_date=2026-11-18
  |  |  |  |-_delta_log
  |  |  |  |-event_date=2026-12-05
  |  |  |  |-event_date=2026-11-22
  |  |  |  |-event_date=2026-11-25
  |  |  |  |-event_date=2026-12-02
  |  |  |  |-event_date=2026-11-13
  |  |  |  |-event_date=2026-11-14
  |  |  |  |-event_date=2026-11-15
  |  |  |  |-event_date=2026-11-12
  |  |  |  |-event_date=2026-12-03
  |  |  |  |-event_date=2026-11-24
  |  |  |  |-event_date=2026-11-23
  |  |  |  |-event_date=2026-12-04
  |  |  |  |-event_date=2026-11-30
  |  |  |  |-event_date=2026-11-09
  |  |-gold
  |  |  |-dim_site
  |  |  |  |-part-00000-6f3cc28a-2cd1-4609-a1a1-a3f639994096-c000.snappy.parquet
  |  |  |  |-part-00001-f6b14fb8-ffcc-4902-99d4-b4ba07b6cd05-c000.snappy.parquet
  |  |  |  |-_delta_log
  |  |  |-fact_sla_site_monthly
  |  |  |  |-part-00001-0bc1599b-a0fd-40c0-9aba-de6cccb05411-c000.snappy.parquet
  |  |  |  |-part-00000-b2a0c17d-9335-41b5-866d-14b98999ca41-c000.snappy.parquet
  |  |  |  |-_delta_log
  |  |  |-dim_device
  |  |  |  |-_delta_log
  |  |  |  |-part-00000-dcb0e20b-4e4b-4b86-be32-c448c6a9d50a-c000.snappy.parquet
  |  |  |  |-part-00001-bdc52a9e-7b28-4600-9752-a7a7203dc551-c000.snappy.parquet
  |  |  |-fact_outage_episode
  |  |  |  |-_delta_log
  |  |  |  |-part-00001-da734a74-c551-4d05-a0f5-3e9792044f9b-c000.snappy.parquet
  |  |  |  |-part-00000-cd57f287-ae8a-40bb-ac9a-fb97b58bc1e8-c000.snappy.parquet
  |  |  |-fact_incident
  |  |  |  |-_delta_log
  |  |  |  |-part-00000-db41f616-c6d4-4c69-a91b-399296a4a133-c000.snappy.parquet
  |  |  |  |-part-00001-d712a663-efa0-4b96-b0ad-dfcf8a9937c3-c000.snappy.parquet
  |  |  |-fact_sla_device_daily
  |  |  |  |-part-00001-c6d9ca74-6bdc-451e-83af-9e96fceb13a3-c000.snappy.parquet
  |  |  |  |-_delta_log
  |  |  |  |-part-00000-97b3c949-1e5e-46d9-86e6-3719362962d7-c000.snappy.parquet
  |  |  |-dim_penalty_tier
  |  |  |  |-_delta_log
  |  |  |  |-part-00001-a8cb0be0-37f9-438a-bcb7-0a01559a1863-c000.snappy.parquet
  |  |  |  |-part-00000-c73497f5-d17d-4299-a6ba-97f8d35e6c30-c000.snappy.parquet
  |  |  |-dim_date
  |  |  |  |-part-00000-3a8e5170-db13-4283-abfd-0e3948fa9e95-c000.snappy.parquet
  |  |  |  |-_delta_log
  |  |  |  |-part-00001-29011824-6aad-4e94-a297-16609209288b-c000.snappy.parquet
  |  |  |-dim_sla_contract
  |  |  |  |-_delta_log
  |  |  |  |-part-00000-7bb1cb76-49cb-48f9-972d-a2c60c14fc86-c000.snappy.parquet
  |  |  |  |-part-00001-f828548f-11de-4ce3-be3d-7fb0efd3589a-c000.snappy.parquet
  |-relatorio_m3_fase2.md
  |-src
  |  |-generator
  |  |  |-__pycache__
  |  |  |  |-generate_data.cpython-313.pyc
  |  |  |-generate_data.py
  |  |-gold
  |  |  |-penalties.py
  |  |  |-gold_job.py
  |  |  |-dimensions.py
  |  |  |-__init__.py
  |  |  |-__pycache__
  |  |  |  |-penalties.cpython-313.pyc
  |  |  |  |-gold_job.cpython-313.pyc
  |  |  |  |-availability.cpython-313.pyc
  |  |  |  |-dimensions.cpython-313.pyc
  |  |  |  |-periods.cpython-313.pyc
  |  |  |  |-__init__.cpython-313.pyc
  |  |  |-periods.py
  |  |  |-availability.py
  |  |-load
  |  |  |-sqlserver.py
  |  |  |-config.py
  |  |  |-__init__.py
  |  |  |-__pycache__
  |  |  |  |-config.cpython-313.pyc
  |  |  |  |-verify.cpython-313.pyc
  |  |  |  |-sqlserver.cpython-313.pyc
  |  |  |  |-sqlserver_load.cpython-313.pyc
  |  |  |  |-__init__.cpython-313.pyc
  |  |  |-sqlserver_load.py
  |  |  |-verify.py
  |  |-transform
  |  |  |-spark_session.py
  |  |  |-__init__.py
  |  |  |-rules.py
  |  |  |-__pycache__
  |  |  |  |-schemas.cpython-313.pyc
  |  |  |  |-reader.cpython-313.pyc
  |  |  |  |-rules.cpython-313.pyc
  |  |  |  |-spark_session.cpython-313.pyc
  |  |  |  |-dedup.cpython-313.pyc
  |  |  |  |-__init__.cpython-313.pyc
  |  |  |  |-writer.cpython-313.pyc
  |  |  |  |-silver_job.cpython-313.pyc
  |  |  |-reader.py
  |  |  |-schemas.py
  |  |  |-dedup.py
  |  |  |-writer.py
  |  |  |-silver_job.py
  |-sql
  |  |-ddl
  |  |  |-00_database.sql
  |  |  |-30_audit.sql
  |  |  |-90_staging.sql
  |  |  |-20_facts.sql
  |  |  |-10_dimensions.sql
  |  |  |-01_login.sql
  |  |-load
  |  |  |-promote.sql
  |  |-views
  |  |  |-20_vw_sla_site_monthly.sql
  |  |  |-30_vw_sla_device_monthly.sql
  |  |  |-40_vw_sla_breaches.sql
  |  |  |-10_vw_sla_site_daily.sql
  |  |  |-50_vw_penalties.sql
  |  |  |-60_vw_data_coverage.sql
```
