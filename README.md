# Boas práticas de Airflow

Coleção de DAGs do Apache Airflow 2.x que demonstram padrões modernos e boas práticas. Cada DAG é um exemplo funcional e independente de um conceito específico.

## DAGs

| # | DAG ID | Padrão demonstrado |
|---|--------|----------------------|
| 01 | `01_taskflow_api` | Decorator `@task`, XComs tipados, `expand()` |
| 02 | `02_dynamic_task_mapping` | `.expand()` para processamento paralelo |
| 03 | `03_sensors_and_hooks` | `HttpSensor` + `BaseHook` customizado |
| 04 | `04_branching_and_xcoms` | `BranchPythonOperator` + XCom pull |
| 05 | `05_data_quality_checks` | `SQLCheckOperator`, `SQLValueCheckOperator` |

## Início rápido

```bash
git clone https://github.com/joaofiorentin1/airflow-best-practices
cd airflow-best-practices
cp .env.example .env
docker compose up -d
```

Interface do Airflow: http://localhost:8080 (admin/admin)

## Executando os testes

```bash
pip install apache-airflow pytest
pytest tests/ -v
```

## Detalhes dos padrões

### 01 — TaskFlow API
Usa o decorator moderno `@task` em vez de `PythonOperator`. Busca o clima de 5 cidades brasileiras, transforma e salva em um arquivo JSON. Demonstra a passagem de XComs tipados entre tasks.

```python
@task()
def fetch_weather(city: str) -> dict:
    ...

raw_data = fetch_weather.expand(city=CITIES)
```

### 02 — Dynamic Task Mapping
Usa `.expand()` para gerar uma instância de task por item de uma lista. Busca dados de municípios do IBGE para 8 estados brasileiros em paralelo — a lista poderia vir de um banco ou arquivo de configuração.

```python
results = fetch_municipalities.expand(state_code=states)
```

### 03 — Sensors e hooks customizados
Demonstra o `HttpSensor` (espera uma API responder antes de prosseguir) e um `WeatherHook` customizado que encapsula toda a lógica de interação com a API, reutilizável entre DAGs.

### 04 — Branching e XComs
Usa `BranchPythonOperator` para direcionar a execução com base em uma checagem de qualidade de dados. Passa dados entre tasks via XComs. Usa `trigger_rule="none_failed_min_one_success"` na task de junção.

### 05 — Qualidade de dados com operadores SQL
Usa operadores SQL nativos para aplicar regras de qualidade sem escrever Python customizado:
- `SQLCheckOperator` — verifica que uma expressão SQL retorna um valor verdadeiro
- `SQLValueCheckOperator` — verifica que um valor está dentro de uma tolerância
- `SQLThresholdCheckOperator` — verifica que um valor está entre os limites mínimo e máximo

## Estrutura do projeto

```
dags/
├── 01_taskflow_api.py
├── 02_dynamic_task_mapping.py
├── 03_sensors_and_hooks.py
├── 04_branching_and_xcoms.py
└── 05_data_quality_checks.py
plugins/
└── hooks/
    └── weather_hook.py       # Hook customizado reutilizável
tests/
└── test_dag_integrity.py     # Valida que todas as DAGs carregam corretamente
```
