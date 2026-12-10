# Daniel da Silva Figueiredo

**Engenharia de Dados & BI | Observabilidade de Infraestrutura e SLA | Python · PySpark · SQL Server · Power BI**

Matosinhos / Grande Porto, Portugal · [LinkedIn](https://linkedin.com/in/daniel-da-silva-figueiredo) · [GitHub](https://github.com/figueiredods)

---

## Perfil

Profissional em transição para Engenharia de Dados e BI, com mais de 15 anos de
rigor em auditoria, conformidade e gestão de risco em organismos públicos
(Polícia Rodoviária Federal e INSS, Brasil) e em análise financeira. Construí
um pipeline Medallion de observabilidade de SLA para serviços geridos de
infraestrutura e telecomunicações, com PySpark, Delta Lake, SQL Server 2022 e
Power BI, validado por 102 testes automatizados e CI no GitHub Actions.

Procuro contribuir para equipas de **Managed Services, observabilidade de
redes e infraestrutura, cloud e dados** da Axians Portugal, transformando
telemetria e incidentes em indicadores de SLA fiáveis (disponibilidade, MTTR,
MTBF e penalidades contratuais) que suportam decisões operacionais e a relação
com o cliente.

---

## Competências técnicas

| Área | Ferramentas e práticas |
| --- | --- |
| Engenharia de dados | Python, PySpark, Delta Lake, arquitetura Medallion (Bronze/Silver/Gold), Pandas, ETL, qualidade de dados e quarentena |
| Bases de dados | SQL Server 2022 / T-SQL (Star Schema, PK/FK/CHECK, views, transações com `XACT_ABORT`), MySQL 8+, CTEs sem fan-out |
| Observabilidade e SLA | Disponibilidade, downtime, MTTR, MTBF, janelas de manutenção, cobertura de medição, penalidades contratuais |
| BI e reporting | Power BI (DAX, KPIs, dashboards executivos), Excel avançado (Power Query, tabelas dinâmicas) |
| DevOps e qualidade | Docker, GitHub Actions (CI), Git, pytest (testes unitários e de integração), Makefile, Linux |
| Governação e risco | Auditoria documental, controlo interno, conformidade regulatória (RGPD, KYC), reporting de gestão |

---

## Projeto em destaque

### Infra SLA Observability · [github.com/figueiredods/proj-2-infra-sla-observability](https://github.com/figueiredods/proj-2-infra-sla-observability)
*PySpark · Delta Lake · SQL Server 2022 (T-SQL) · Docker · GitHub Actions · Power BI · pytest*

Pipeline de ponta a ponta que mede o SLA de 200 equipamentos em 20 sites
(144 mil medições horárias e incidentes sintéticos, 30 dias), com o problema
real dos serviços geridos: relatórios diário e mensal que têm de contar
exatamente os mesmos minutos.

- **Silver com qualidade auditável:** 9 regras de qualidade em PySpark;
  270 registos inválidos isolados numa quarentena Delta com o motivo de cada
  rejeição, e reconciliação testada `bronze = silver + quarentena + duplicados`.
- **Regras de SLA exatas na Gold:** fusão de falhas sobrepostas e contíguas em
  episódios únicos; invariante de **1 440 minutos por equipamento/dia**;
  downtime diário = mensal = soma dos episódios (18 960 min); MTTR e MTBF.
- **Penalidades contratuais sem float:** cálculo em `Decimal` com
  arredondamento HALF_UP, recalculado numa view SQL para detetar divergências.
- **Star Schema em SQL Server:** PK, FK e `CHECK` que impõem as invariantes,
  6 views analíticas para Power BI e login de aplicação com privilégio mínimo.
- **Carga atómica e resiliente:** staging → produção numa única transação com
  `SET XACT_ABORT ON`, auditoria de cada carga, verificação de paridade
  Delta = SQL Server e tratamento de mensagens de erro em bytes do pymssql.
- **Qualidade contínua:** 102 testes automatizados aprovados (pytest, incluindo
  integração real com SQL Server 2022 em Docker) e CI no GitHub Actions.

### VAT Reconciliation & EU Risk Analytics · [GitHub](https://github.com/figueiredods/vat-reconciliation-risk-analytics)
*Python · Pandas · MySQL 8+ · Power BI (DAX) · pytest*

- Reconciliação financeira e risco fiscal (IVA UE) sobre 99 441 encomendas, com
  Star Schema em MySQL, cálculos monetários exatos e 18 testes automatizados.
- 100 % de recall material (> 0,01 €) e 0 % de falsos positivos na simulação;
  dashboard executivo de 4 páginas em Power BI.

---

## Experiência profissional

### Data Analyst & Consultor Financeiro | 2022 – presente
*Boa Vista Investimentos / atuação independente · remoto*
- Análise quantitativa de ativos, risco de carteiras e perfis de clientes.
- Modelos de controlo financeiro e conciliação de dados, reduzindo falhas
  manuais.
- Auditoria de registos em CRM e plataformas financeiras, com conformidade
  regulatória.
- Relatórios periódicos de indicadores e riscos para interlocutores não
  técnicos.

### Técnico Superior de Operações, Fiscalização e Controlo Documental | 2013 – 2021
*Polícia Rodoviária Federal (PRF) · Brasil*
- Análise de dados operacionais multi-fonte para detetar anomalias e otimizar
  recursos, em contexto de elevada exigência.
- Análise de inteligência e avaliação de risco em 7 estados de fronteira e mais
  de 20 operações conjuntas.
- Auditoria de documentação e conformidade legal, com relatórios técnicos
  estruturados.

### Técnico Administrativo e de Auditoria | 2005 – 2013
*Instituto Nacional do Seguro Social (INSS) · Brasil*
- Gestão e auditoria de bases de dados de beneficiários em larga escala,
  garantindo integridade e confidencialidade.
- Instrução e análise de processos complexos face à legislação, com pareceres
  técnicos fundamentados.

---

## Formação

- **CTeSP em Tecnologias e Programação de Sistemas de Informação (Nível 5)**,
  ATEC – Academia de Formação, Matosinhos · em curso (pós-laboral), conclusão
  prevista em setembro de 2028; inclui estágio em contexto de trabalho.
- **Pós-Graduação em Direito Processual Civil**, UNIPÊ, Brasil · 2008 – 2009.
- **Licenciatura em Direito**, UNIPÊ, Brasil · 2002 – 2007.

---

## Idiomas

Português (nativo) · Inglês (intermédio, B2)

---

## Porque a Axians

- **Managed Services:** experiência a transformar regras contratuais em
  métricas verificáveis, exatamente o que um SLA exige.
- **Observabilidade de redes e infraestrutura:** projeto construído sobre
  telemetria de equipamentos, incidentes e janelas de manutenção.
- **Rigor de auditoria:** 15+ anos a garantir que cada número tem origem,
  justificação e controlo, aplicados agora a pipelines de dados testados.
