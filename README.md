# 📊 Pipeline ETL + Interface Conversacional — PNAD Contínua (IBGE)

Solução completa de **Engenharia de Dados** com **interface em linguagem natural** para coletar, tratar, armazenar, orquestrar e consultar **indicadores do mercado de trabalho** de todos os estados brasileiros, a partir dos dados da **PNAD Contínua Trimestral** disponibilizados pelo IBGE.

---

## 🎯 Objetivo do Projeto

Construir uma solução de ponta a ponta que:

- Consome a **API pública do IBGE** (Agregado 4093) para três indicadores-chave do mercado de trabalho;
- **Transforma e normaliza** os dados brutos, tratando ausências e enriquecendo com metadados;
- **Persiste** os dados curados no **MongoDB Atlas** com *upsert* idempotente;
- **Orquestra** o pipeline com **Prefect** (flows e tasks, com *retry* automático);
- **Expõe** os dados via **servidor MCP** para consulta por clientes de IA (Claude Desktop, Cursor, etc.);
- Oferece uma **interface conversacional** em linguagem natural via **Streamlit + GPT‑4o mini**.

---

## 📡 Fonte dos Dados

| Campo           | Valor                                                    |
|-----------------|----------------------------------------------------------|
| **API**         | [IBGE — Dados Agregados v3](https://servicodados.ibge.gov.br/api/docs/agregados) |
| **Pesquisa**    | PNAD Contínua Trimestral                                 |
| **Agregado**    | 4093                                                     |
| **Variáveis**   | 4099 (Desocupação), 4100 (Participação), 9173 (Informalidade) |
| **Localidades** | Todos os 27 estados brasileiros (nível geográfico N3)    |
| **Categorias**  | Total (6794), Homens (4), Mulheres (5)                   |
| **Período**     | 2012T1 – 2025T4 (granularidade trimestral)               |

### Indicadores coletados

| Chave           | Variável IBGE                              | ID   |
|-----------------|--------------------------------------------|------|
| `desocupacao`   | Taxa de desocupação                        | 4099 |
| `participacao`  | Taxa de participação na força de trabalho  | 4100 |
| `informalidade` | Taxa de informalidade                      | 9173 |

---

## 🗂️ Estrutura do Projeto

```
.
├── src/
│   ├── __init__.py
│   ├── extract.py        # Extração dos dados via API do IBGE (com retry)
│   ├── transform.py      # Normalização, conversão de tipos, metadados
│   └── load.py           # Carga no MongoDB Atlas com upsert idempotente
├── main.py               # Orquestração Prefect (flows + tasks)
├── mcp_server.py         # Servidor MCP com 5 tools de consulta
├── app.py                # Interface Streamlit (chat em linguagem natural)
├── requirements.txt      # Dependências do projeto
├── .env                  # Credenciais (NÃO versionar — ver .gitignore)
└── README.md
```

> ⚠️ **Importante:** os módulos `extract.py`, `transform.py` e `load.py` **precisam estar dentro da pasta `src/`** (com um arquivo `__init__.py`), pois `main.py` os importa via `from src.extract import Extract`. Manter esses arquivos na raiz fará o pipeline falhar com `ModuleNotFoundError`.

---

## 🔄 Arquitetura da Solução

### Pipeline ETL

```
API IBGE (PNAD Contínua — Agregado 4093)
        │
        ▼
   [ Extract ]  ──  src/extract.py
   • Busca 3 variáveis × 27 UFs × 3 categorias de sexo
   • Paginação por lotes de UFs (batch_size configurável)
   • Retry automático com backoff exponencial
   • Validação de status HTTP e do JSON de resposta
        │
        ▼
   [ Transform ]  ──  src/transform.py
   • Converte período YYYYTT → label legível ("1º Trim/2025")
   • Normaliza taxa: string com vírgula → float (None se "..." ou "-")
   • Enriquece com: uf_sigla, ano, trimestre, atualizado_em
   • Descarta períodos malformados
        │
        ▼
    [ Load ]  ──  src/load.py
   • Upsert bulk no MongoDB Atlas (bulk_write com UpdateOne)
   • Chave composta: periodo + uf_sigla + id_variavel + categoria_sexo
   • Cria índices automaticamente na primeira execução
   • Credenciais EXCLUSIVAMENTE via variáveis de ambiente
```

### Orquestração Prefect

```
Flow: etl_ibge
├── Task: task_extract    (retries=2, retry_delay=30s)
├── Task: task_transform
└── Task: task_load
```

### Interface Conversacional

```
Pergunta do usuário (Streamlit)
        │
        ▼
   [ GPT-4o mini ]  interpreta a pergunta e aciona as tools MCP
        │
        ▼
   [ Servidor MCP ]  consulta o MongoDB e retorna dados estruturados
        │
        ▼
   [ GPT-4o mini ]  gera resposta em linguagem natural
        │
        ▼
   Resposta exibida no chat Streamlit
```

---

## 🚀 Instalação

### Pré-requisitos

- **Python 3.10+** (o código usa a sintaxe de união de tipos `list[str] | None`)
- Acesso à internet (API do IBGE, OpenAI, MongoDB Atlas)
- Cluster MongoDB Atlas
- Chave de API da OpenAI (necessária apenas para `app.py`)

### Passos

```bash
# Clone o repositório
git clone https://github.com/<seu-usuario>/<nome-do-repositorio>.git
cd <nome-do-repositorio>

# Crie e ative um ambiente virtual
python -m venv .venv
source .venv/bin/activate      # Linux/Mac
.venv\Scripts\activate         # Windows

# Instale as dependências
pip install -r requirements.txt
```

### Variáveis de Ambiente

Crie um arquivo `.env` na raiz do projeto:

```env
# MongoDB Atlas
DB_USER=seu_usuario_mongodb
DB_PASSWORD=sua_senha_mongodb
DB_HOST=cluster0.xxxxxxx.mongodb.net

# OpenAI (necessário apenas para app.py)
OPENAI_API_KEY=sua_chave_openai
```

> ⚠️ **Nunca** faça commit do arquivo `.env`. Garanta que ele esteja listado no `.gitignore`.

---

## ▶️ Como Executar o ETL

### Execução completa (todas as 27 UFs e os 3 indicadores)

```bash
python main.py
```

### Execução parcial (subconjunto de UFs ou variáveis)

```python
from main import etl_ibge

# Apenas Pernambuco e São Paulo, somente desocupação
etl_ibge(ufs=["PE", "SP"], variaveis=["desocupacao"])
```

---

## ▶️ Como Executar o Prefect

### Opção 1 — Execução local, sem servidor

```bash
python main.py
```

O flow é executado imediatamente e os logs aparecem no terminal.

### Opção 2 — Com servidor Prefect (UI local)

```bash
# Terminal 1: iniciar o servidor Prefect
prefect server start

# Terminal 2: executar o flow
python main.py
```

Acesse a UI em `http://localhost:4200` para acompanhar runs, logs e agendamentos.

### Agendamento periódico (opcional)

```python
from prefect.deployments import Deployment
from prefect.server.schemas.schedules import CronSchedule
from main import etl_ibge

deployment = Deployment.build_from_flow(
    flow=etl_ibge,
    name="etl-ibge-semanal",
    schedule=CronSchedule(cron="0 6 * * 1"),  # toda segunda às 06h
)
deployment.apply()
```

---

## ▶️ Como Executar o Servidor MCP

### Modo stdio (padrão — para clientes MCP como o Claude Desktop)

```bash
python mcp_server.py
```

### Integração com o Claude Desktop

Adicione ao seu `claude_desktop_config.json` (use **caminhos absolutos** para o Python do ambiente virtual e para o script):

```json
{
  "mcpServers": {
    "ibge-pnad": {
      "command": "/caminho/absoluto/.venv/bin/python",
      "args": ["/caminho/absoluto/mcp_server.py"],
      "env": {
        "DB_USER": "seu_usuario_mongodb",
        "DB_PASSWORD": "sua_senha_mongodb",
        "DB_HOST": "cluster0.xxxxxxx.mongodb.net"
      }
    }
  }
}
```

### Tools MCP disponíveis

| Tool                  | Descrição                                                          |
|-----------------------|--------------------------------------------------------------------|
| `listar_opcoes`       | Retorna valores válidos para variável, UF e sexo                   |
| `consultar_indicador` | Série histórica de uma variável para UF + sexo + intervalo de anos |
| `comparar_por_sexo`   | Compara Total × Homens × Mulheres para uma UF                      |
| `comparar_ufs`        | Compara múltiplos estados para um indicador + sexo + período       |
| `buscar_por_periodo`  | Snapshot de um trimestre específico para todas as UFs (ranking)    |

---

## ▶️ Como Executar a Interface Conversacional

```bash
streamlit run app.py
```

Acesse em `http://localhost:8501`.

**Exemplos de perguntas:**
- "Qual foi a taxa de desocupação de Pernambuco no 1º trimestre de 2023?"
- "Compare a informalidade entre homens e mulheres em SP de 2019 a 2024"
- "Quais estados tinham maior taxa de desocupação no 2º trimestre de 2020?"
- "Mostre a evolução da participação na força de trabalho no Nordeste"

---

## 🗄️ Modelagem no MongoDB Atlas

### Coleção: `ibge.pnad_continua`

Cada documento representa **um único ponto de dado**: a combinação de variável + UF + sexo + trimestre.

```json
{
  "id_variavel":      4099,
  "variavel":         "Taxa de desocupação",
  "unidade":          "%",
  "uf_sigla":         "PE",
  "uf_nome":          "Pernambuco",
  "nivel_geografico": "Unidade da Federação",
  "categoria_sexo":   "Total",
  "periodo":          "202501",
  "ano":              2025,
  "trimestre":        1,
  "label":            "1º Trim/2025",
  "taxa":             12.4,
  "atualizado_em":    "2025-06-01T10:30:00+00:00"
}
```

### Justificativa: um documento por ponto de dado (e não por série)

Um modelo que agrupasse toda a série temporal de uma UF em um único documento
(`serie_temporal: {"202501": "12.4", ...}`) traria problemas:

- **Consulta ineficiente**: filtrar por período exigiria `$match` em sub-campos aninhados, inviabilizando índices simples.
- **Upsert inviável**: não seria possível atualizar um único trimestre sem reescrever o documento inteiro.
- **Escalabilidade ruim**: o documento cresceria indefinidamente a cada novo trimestre.

O modelo adotado (um documento por ponto) permite:

- **Upsert idempotente** pela chave composta (`periodo + uf_sigla + id_variavel + categoria_sexo`);
- **Índices eficientes** para todas as dimensões de consulta;
- **Consultas flexíveis** por qualquer combinação de filtros.

### Índices

| Nome             | Campos                                            | Tipo     |
|------------------|---------------------------------------------------|----------|
| `idx_upsert_key` | periodo + uf_sigla + id_variavel + categoria_sexo | Único    |
| `idx_uf`         | uf_sigla                                          | Simples  |
| `idx_variavel`   | variavel                                          | Simples  |
| `idx_sexo`       | categoria_sexo                                    | Simples  |
| `idx_periodo`    | periodo                                           | Simples  |
| `idx_ano_trim`   | ano + trimestre                                   | Composto |

---

## 📦 Dependências

| Pacote          | Finalidade                                              |
|-----------------|---------------------------------------------------------|
| `requests`      | Requisições HTTP para a API do IBGE                     |
| `python-dotenv` | Carregamento de variáveis de ambiente                   |
| `pymongo`       | Conexão e operações com o MongoDB Atlas                 |
| `prefect`       | Orquestração do pipeline ETL (flows e tasks)            |
| `fastmcp`       | Criação do servidor MCP e client para consumo das tools |
| `openai`        | Integração com o modelo GPT-4o mini                     |
| `streamlit`     | Interface web para o chat conversacional                |

---

## 👥 Integrantes

| Nome            | GitHub                                       |
|-----------------|----------------------------------------------|
| Filipe Oliveira | [@RedAkasha](https://github.com/RedAkasha)   |
| Gibson Rocha    |                                              |
| José Bruno      |                                              |
| Kiara Ferreira  |                                              |
| Vitor de Lima   |                                              |

---

## 📄 Licença

Projeto desenvolvido para fins acadêmicos — Disciplina de Projetos, Curso de Banco de Dados.
