# infra-sla-observability

Pipeline de telemetria e SLA para serviços geridos de infraestrutura e telecom.

> Projeto de portfólio com dados sintéticos. Sem ligação à Axians nem a clientes reais.
> Estado: em planeamento. Marcar cada secção só depois de implementada.

## 1. Problema de negócio
Um prestador de serviços geridos precisa de saber que sites falham o SLA, quanto demora a recuperação e qual o custo contratual.

## 2. Arquitetura
Gerador Python -> Bronze (dados crus) -> Silver (PySpark + Delta: limpeza, deduplicação, quarentena) -> Gold (Star Schema em SQL Server) -> CSV -> Power BI Web

## 3. Modelo de dados
| Tabela | Grão |
|---|---|
| fact_telemetry_hourly | equipamento x hora |
| fact_incident | incidente |
| dim_device | equipamento |
| dim_site | site |
| dim_sla_contract | contrato (meta, penalização) |
| dim_date | dia |

## 4. Métricas de negócio
| Métrica | Definição |
|---|---|
| Disponibilidade vs SLA (%) | (minutos do período - indisponibilidade não planeada) / minutos do período, face à meta contratual |
| MTTR (min) | soma dos tempos de resolução / n.º de incidentes resolvidos |
| Penalização SLA simulada (EUR) | regra contratual aplicada ao incumprimento, calculada com Decimal |

## 5. Stack
Python, PySpark, Delta Lake, SQL Server (T-SQL), Docker Compose, pytest, GitHub Actions, Power BI (DAX)

## 6. Estrutura
```
data/{bronze,silver,gold}/
src/{generator,transform,load}/
sql/{ddl,views}/
tests/
dashboard/
docs/
.github/workflows/
docker-compose.yml
Makefile
```

## 7. Como executar
Pré-requisitos e comandos (preencher após implementação).

## 8. Qualidade de dados e testes
Regras de validação, registos em quarentena, cobertura pytest, estado do CI.

## 9. Dashboard
Capturas: visão SLA, incidentes, equipamentos críticos.

## 10. Resultados
Apenas valores medidos na execução, identificados como simulados.

## 11. Limites e próximos passos
Dados sintéticos; sem produção; extensão opcional para Microsoft Fabric.
