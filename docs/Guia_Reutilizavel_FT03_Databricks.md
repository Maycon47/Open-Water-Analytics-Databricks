# FT03 | Guia reutilizável de construção de um pipeline End-to-End no Databricks

**Modelo de referência:** Open Water Analytics  
**Público:** estudantes de Engenharia de Dados, inclusive iniciantes em APIs REST.  
**Ambiente de referência:** Databricks Free Edition, Serverless, Python, PySpark, SQL, Unity Catalog, Delta Lake, Workflows, VS Code, Git e GitHub.  
**Uso obrigatório:** este guia deve ser utilizado junto com o documento oficial de requisitos do FT03.

> **Fonte de verdade:** o documento oficial de requisitos prevalece sobre este modelo. Não invente, suprima ou substitua critérios do enunciado.

---

## 1. Como utilizar este guia

1. Anexe o documento oficial do FT03 à conversa dedicada no ChatGPT.
2. Solicite a leitura integral e a extração dos requisitos obrigatórios e opcionais.
3. Crie uma matriz requisito → implementação → evidência → critério de aceite.
4. Utilize o ChatGPT para planejamento, aprendizado e revisão técnica.
5. Utilize o Genie Code no workspace Databricks para auxiliar na análise, desenvolvimento, execução e documentação.
6. Utilize VS Code para organizar arquivos locais e Git/GitHub para versionamento.

### Divisão de responsabilidades

| Ferramenta | Responsabilidade |
|---|---|
| ChatGPT | Interpretar requisitos, ensinar conceitos, planejar, elaborar prompts e revisar código/resultados. |
| Databricks Genie Code | Analisar workspace, auxiliar na criação/edição de notebooks, desenvolver código, executar consultas e apoiar documentação no Databricks. |
| VS Code | Editar arquivos, organizar o projeto e trabalhar com Git. |
| Git/GitHub | Versionar código e documentação, manter histórico e publicar o projeto. |
| Documentação oficial das APIs | Confirmar endpoints, parâmetros, autenticação, paginação, limites e estrutura das respostas. |

O Genie Code é o assistente de desenvolvimento dentro do Databricks. Sua disponibilidade e capacidades dependem da edição, versão e ambiente. Não confundir Genie Code com Genie Spaces ou outros recursos Genie.

### Protocolo de trabalho

- Trabalhar uma fase por vez.
- Compreender a API antes de automatizar a ingestão.
- Solicitar diagnóstico antes de alterar recursos existentes.
- Revisar propostas do Genie Code antes de aprovar mudanças.
- Não executar operações destrutivas sem autorização explícita.
- Diferenciar planejado, implementado, executado e comprovado.
- Preservar versões anteriores e histórico Git.
- Priorizar recursos gratuitos e registrar limitações do ambiente.
- Nunca inserir tokens, senhas ou chaves no código, logs ou Git.
- Não fabricar evidências ou declarar sucesso sem execução comprovada.

---

## 2. Seleção e combinação das APIs

O projeto deve utilizar pelo menos duas fontes relacionadas, conforme o documento oficial. A relação precisa ser tecnicamente justificável e baseada em campos reais.

### APIs sugeridas

| API | Domínio e dados possíveis | Observações |
|---|---|---|
| USGS Water Data | Estações, localidades, medições e séries hidrológicas | Boa referência para dados de monitoramento dos Estados Unidos. Priorize a documentação atual. |
| Open-Meteo | Previsão horária/diária, temperatura, precipitação e vento | Consulta por coordenadas; útil para dados temporais e JSON aninhado. |
| ANA HidroWeb Service | Estações, chuva, vazão e cotas no Brasil | Verifique autenticação, credenciais e condições de acesso. |
| OpenAQ | Localizações, sensores e medições de qualidade do ar | Confira autenticação, limites e disponibilidade dos endpoints. |
| NASA POWER | Variáveis meteorológicas e ambientais georreferenciadas | Alternativa para séries temporais por localização. |

### Documentação oficial

- USGS Water Data: https://api.waterdata.usgs.gov/docs/
- Open-Meteo: https://open-meteo.com/en/docs
- ANA HidroWeb: https://www.ana.gov.br/hidrowebservice/swagger-ui/index.html
- OpenAQ: https://docs.openaq.org/
- NASA POWER: https://power.larc.nasa.gov/docs/services/

Confirme endpoints, autenticação, limites e condições de uso no momento do desenvolvimento. Não presuma que todos os serviços são anônimos, gratuitos ou ilimitados.

### Combinações sugeridas

| Trilha | APIs | Característica |
|---|---|---|
| A | USGS + Open-Meteo | Reproduz a proposta do Open Water Analytics e associa localidades a previsões meteorológicas por coordenadas. |
| B | ANA + Open-Meteo | Hidrologia brasileira e meteorologia; verificar previamente o acesso à ANA. |
| C | OpenAQ + Open-Meteo | Sensores/localizações de qualidade do ar e meteorologia; respeitar granularidade e limitações. |
| D | NASA POWER + outra API geográfica | Dados ambientais e temporais, desde que exista chave de relacionamento válida. |

**Recomendação para iniciantes:** trilha A, pois existe uma arquitetura de referência no repositório Open Water Analytics. Use-o como exemplo de organização e decisões técnicas, não como código para copiar sem compreender.

### Cuidados com a relação entre fontes

- Qual entidade conecta as fontes?
- A relação é por identificador, latitude/longitude, código de estação ou período?
- Qual a precisão das coordenadas?
- Qual a granularidade de cada resposta?
- A fonte representa cadastro, observação, previsão ou medição?
- Há risco de associar locais ou períodos diferentes?
- As perguntas de negócio podem ser respondidas sem afirmar causalidade indevida?

Exemplo: o cadastro de localidades de monitoramento do USGS pode ser associado a previsões meteorológicas do Open-Meteo por coordenadas. Isso não transforma previsão meteorológica em medição hidrológica nem comprova relação causal com qualidade da água.

---

## 3. Checklist mestre

Marque cada item somente quando houver evidência suficiente. A matriz oficial de requisitos continua sendo a referência de aceite.

### Fase 1 — Requisitos, planejamento e arquitetura

- [ ] Anexar o documento oficial ao ChatGPT.
- [ ] Solicitar leitura integral.
- [ ] Separar requisitos obrigatórios e opcionais.
- [ ] Criar matriz requisito → implementação → evidência → critério de aceite.
- [ ] Definir domínio e objetivo.
- [ ] Escolher duas APIs relacionadas.
- [ ] Confirmar documentação e disponibilidade dos endpoints.
- [ ] Identificar entidades, chaves e granularidade.
- [ ] Definir as perguntas de negócio exigidas.
- [ ] Definir arquitetura de ingestão e Medalhão.
- [ ] Aprovar o plano antes do desenvolvimento.

### Fase 2 — Aprendizado e exploração das APIs

- [ ] Entender HTTP, REST, endpoint, método, header e parâmetro.
- [ ] Identificar autenticação.
- [ ] Fazer uma requisição GET isolada para cada API.
- [ ] Verificar status HTTP e headers.
- [ ] Interpretar a resposta JSON.
- [ ] Identificar arrays, objetos aninhados e campos opcionais.
- [ ] Identificar paginação, filtros e limites.
- [ ] Testar uma página ou recorte pequeno.
- [ ] Testar erros e respostas inválidas.
- [ ] Documentar o contrato técnico de cada endpoint.

### Fase 3 — Ambiente e repositório

- [ ] Criar repositório GitHub exclusivo.
- [ ] Criar estrutura de diretórios.
- [ ] Configurar VS Code e Python.
- [ ] Criar ambiente virtual e instalar dependências.
- [ ] Criar `.gitignore`.
- [ ] Ignorar `.env`, `.venv/`, `venv/`, `.bundle/`, caches e temporários.
- [ ] Configurar Git e remote.
- [ ] Configurar workspace Databricks.
- [ ] Confirmar recursos e limites da Free Edition.
- [ ] Criar catálogo, schemas e Volume conforme os requisitos.
- [ ] Testar leitura e escrita no Volume.

### Fase 4 — Ingestão e Landing

- [ ] Criar cliente HTTP reutilizável.
- [ ] Configurar timeout.
- [ ] Implementar retries e backoff exponencial.
- [ ] Respeitar `Retry-After`, quando disponível.
- [ ] Implementar paginação.
- [ ] Validar status e payload JSON.
- [ ] Implementar parâmetros dinâmicos.
- [ ] Criar identificador único por lote.
- [ ] Extrair e validar todas as fontes do lote antes de iniciar a persistência.
- [ ] Garantir que uma falha em qualquer fonte não deixe arquivos parciais/órfãos na Landing.
- [ ] Gravar os envelopes das fontes somente após a extração completa, com o mesmo identificador de lote.
- [ ] Testar controladamente o cenário em que uma fonte responde e outra falha.
- [ ] Gravar JSON original no Volume.
- [ ] Organizar arquivos por fonte, entidade e data.
- [ ] Evitar sobrescrever lotes anteriores.
- [ ] Registrar data/hora UTC e caminho de origem.
- [ ] Testar nova extração e replay do mesmo lote.

### Fase 5 — Bronze

- [ ] Ler arquivos da Landing.
- [ ] Criar tabelas Delta gerenciadas.
- [ ] Preservar estrutura original tanto quanto possível.
- [ ] Adicionar `_ingestion_ts` e `_source_file`.
- [ ] Preservar rastreabilidade por lote.
- [ ] Definir chaves considerando a granularidade real.
- [ ] Implementar carga idempotente.
- [ ] Validar duplicidades intralote.
- [ ] Testar reprocessamento do mesmo lote.
- [ ] Confirmar que nova extração gera lote independente.

### Fase 6 — Silver

- [ ] Padronizar nomes em `snake_case`.
- [ ] Aplicar tipagem adequada.
- [ ] Desaninhar estruturas JSON.
- [ ] Tratar nulos e valores inválidos.
- [ ] Remover duplicidades conforme chaves de negócio.
- [ ] Definir regra determinística de sobrevivência (por exemplo, `row_number()` com ordenação explícita por timestamp e desempate estável); não depender de `dropDuplicates` quando a linha sobrevivente impactar o resultado.
- [ ] Reexecutar a transformação e comparar os resultados para comprovar estabilidade/idempotência.
- [ ] Validar relacionamentos e integridade referencial.
- [ ] Documentar regras de qualidade.
- [ ] Implementar carga incremental.
- [ ] Implementar `MERGE`/upsert quando aplicável.
- [ ] Comprovar idempotência por reexecução controlada.

### Fase 7 — Gold

- [ ] Definir modelo dimensional ou agregações analíticas.
- [ ] Documentar granularidade de dimensões e fatos.
- [ ] Definir chaves e relacionamentos.
- [ ] Criar métricas e agregações.
- [ ] Responder às perguntas de negócio definidas.
- [ ] Criar tabelas Delta gerenciadas.
- [ ] Adicionar comentários de tabelas e colunas exigidos.
- [ ] Validar contagens e resultados.
- [ ] Comparar resultados com Silver e fontes.

### Fase 8 — Delta Lake e Unity Catalog

- [ ] Consultar histórico Delta.
- [ ] Demonstrar Time Travel, se exigido.
- [ ] Consultar `DESCRIBE DETAIL`.
- [ ] Avaliar arquivos e tamanho das tabelas.
- [ ] Executar `OPTIMIZE` quando suportado e pertinente.
- [ ] Registrar se houve compactação efetiva.
- [ ] Documentar retenção e janela de Time Travel.
- [ ] Avaliar `VACUUM` sem comprometer histórico exigido.
- [ ] Documentar tabelas e colunas no Unity Catalog.
- [ ] Registrar limitações do ambiente gratuito.

### Fase 9 — Workflows e execução

- [ ] Parametrizar notebooks com widgets.
- [ ] Criar Workflow multi-task.
- [ ] Configurar dependências na ordem correta.
- [ ] Validar caminhos de todos os notebooks.
- [ ] Validar parâmetros e valores padrão.
- [ ] Configurar computação compatível.
- [ ] Validar concorrência e comportamento em falhas.
- [ ] Testar falha parcial da ingestão e comprovar que nenhum lote incompleto é persistido.
- [ ] Executar tarefas isoladamente quando necessário.
- [ ] Executar pipeline End-to-End.
- [ ] Guardar Run ID, estado, duração e evidências.
- [ ] Confirmar resultados nas tabelas finais.

### Fase 10 — Documentação e publicação

- [ ] Criar README principal.
- [ ] Documentar arquitetura com diagrama Mermaid.
- [ ] Criar dicionário de dados.
- [ ] Documentar APIs e endpoints.
- [ ] Documentar notebooks.
- [ ] Criar relatório técnico final.
- [ ] Criar matriz de requisitos com status e evidências.
- [ ] Exportar notebooks em formatos versionáveis conforme exigido.
- [ ] Revisar `.gitignore`.
- [ ] Verificar ausência de credenciais.
- [ ] Validar caminhos e arquivos.
- [ ] Fazer commit.
- [ ] Fazer push.
- [ ] Conferir o repositório publicado.

---

## 4. Prompts para ChatGPT

Anexe o documento oficial antes de executar o primeiro prompt.

### PROMPT C01 — Contextualização e leitura dos requisitos

```text
Atue como orientador técnico especializado em Engenharia de Dados, Python, PySpark, SQL e Databricks.

Estou desenvolvendo o projeto final FT03. Vou fornecer o documento oficial de requisitos, que será a fonte de verdade do projeto.

Leia integralmente o documento e:
1. Identifique todos os requisitos obrigatórios e opcionais.
2. Preserve a intenção e a redação técnica dos critérios.
3. Crie uma matriz com requisito, implementação esperada, evidência e critério de aceite.
4. Identifique entregáveis, dependências e riscos.
5. Organize a implementação em fases.
6. Defina o que deve ser demonstrado para comprovar cada requisito.

Ambiente: Databricks Free Edition, Serverless, Python, PySpark, SQL, Delta Lake, Unity Catalog, Workflows, VS Code, Git e GitHub. Também utilizarei Genie Code no Databricks.

Oriente uma etapa por vez. Não desenvolva código antes de concluir a análise.
```

### PROMPT C02 — Seleção das APIs

```text
Atue como arquiteto de dados especializado em integração de APIs REST.

Precisamos selecionar duas APIs públicas ou com camada gratuita, adequadas ao documento oficial do FT03.

Avalie USGS Water Data, Open-Meteo, ANA HidroWeb, OpenAQ, NASA POWER e outras alternativas pertinentes.

Para cada API, confirme na documentação oficial: endpoints, métodos HTTP, autenticação, parâmetros, paginação, limites, estrutura JSON, campos de relacionamento, granularidade, estabilidade e condições de uso.

Compare a complexidade para iniciantes e a compatibilidade com Databricks Free Edition.

Recomende uma combinação tecnicamente justificável. Não invente endpoints ou capacidades. Não escreva código ainda.
```

### PROMPT C03 — Contrato e modelo de dados

```text
Com base nas APIs selecionadas e nos testes realizados, documente entidades, campos, chaves, granularidade e relacionamentos.

Defina as perguntas de negócio e proponha o modelo analítico Gold. Identifique incompatibilidades entre fontes e riscos de relacionamento incorreto.

Apresente diagrama Mermaid, dicionário preliminar e regras de associação.

Não implemente código antes de aprovarmos o modelo.
```

### PROMPT C04 — Revisão de cada etapa

```text
Vou fornecer a proposta, o código ou o resultado produzido pelo Genie Code.

Faça revisão técnica comparando com:
1. Documento oficial de requisitos.
2. Arquitetura aprovada.
3. Contrato das APIs.
4. Código existente.
5. Critérios de aceite da fase.

Classifique achados por prioridade e explique impacto, correção recomendada e teste necessário.

Não aprove mudanças apenas porque o código parece correto. Diferencie análise estática de execução comprovada.
```

---

## 5. Prompts para Databricks Genie Code

Envie estes prompts dentro do workspace Databricks. Antes de qualquer alteração, peça diagnóstico e proposta. Aprove a implementação somente após revisar a resposta.

### PROMPT G01 — Diagnóstico inicial do workspace

```text
Atue como Engenheiro de Dados Sênior especializado em Databricks.

Estou iniciando o projeto FT03. O documento oficial de requisitos já foi analisado e a arquitetura está sendo definida.

Faça uma análise somente de leitura do workspace. Identifique catálogo, schemas, Volumes e permissões, computação disponível, notebooks, bibliotecas, configurações e limitações do Databricks Free Edition.

Compare o estado atual com os requisitos aprovados.

Não crie, altere, mova ou exclua recursos. Apresente diagnóstico e aguarde aprovação.
```

### PROMPT G02 — Exploração técnica das APIs

```text
Analise a documentação e os exemplos de resposta das APIs escolhidas.

Para cada endpoint, identifique método e URL, parâmetros, autenticação, headers, status HTTP, estrutura JSON, campos obrigatórios/opcionais, arrays e objetos aninhados, paginação, limites e erros.

Se o workspace permitir requisições de teste, realize apenas testes pequenos e não destrutivos, respeitando os limites da API.

Não grave dados em tabelas nem crie o pipeline. Apresente exemplos reais de payload e explique sua estrutura.
```

### PROMPT G03 — Estrutura dos notebooks e módulos

```text
Com base na arquitetura aprovada, proponha a estrutura de diretórios e notebooks. Considere, quando compatível com os requisitos: 00_setup, 01_ingestion, 02_bronze, 03_silver, 04_gold, 05_governance, src, workflows, docs e tests.

Explique o propósito de cada componente, dependências e interfaces. Evite duplicar lógica entre notebooks e módulos.

Não altere arquivos existentes sem autorização.
```

### PROMPT G04 — Cliente HTTP e ingestão

```text
Implemente a arquitetura de ingestão para as duas APIs.

Requisitos: cliente HTTP reutilizável, timeout configurável, tratamento de status HTTP e exceções, retry com backoff exponencial, respeito a Retry-After quando disponível, paginação conforme o contrato real, validação do JSON, parâmetros dinâmicos, logs e identificação única por lote. Quando o lote depende de mais de uma fonte, extraia e valide todas as respostas antes de persistir qualquer envelope; uma falha não pode deixar artefatos parciais que aparentem uma execução completa.

Antes de implementar, apresente diagnóstico, estratégia, arquivos que serão alterados e testes previstos. Depois da aprovação, entregue o código completo.
```

### PROMPT G05 — Landing

```text
Implemente a gravação dos JSON originais no Unity Catalog Volume.

Organize por fonte, entidade e data. Cada execução deve ter identidade própria e não sobrescrever lotes anteriores. Registre batch_id, horário UTC, origem e caminho do arquivo. Se duas ou mais fontes formarem um único lote lógico, só inicie a persistência depois que todas forem extraídas e validadas; todos os envelopes devem compartilhar o mesmo batch_id.

Trate falhas de escrita e não considere a extração concluída antes de confirmar a gravação.

Apresente primeiro a proposta. Não exclua arquivos existentes nem execute limpeza.
```

### PROMPT G06 — Bronze

```text
Desenvolva a camada Bronze em Delta gerenciada.

Requisitos: leitura da Landing, preservação do payload original, _ingestion_ts, _source_file, rastreabilidade de lote, validação de duplicidades intralote e idempotência.

Defina chaves considerando a granularidade real de cada fonte. Não use hash de conteúdo como única identidade do lote se isso confundir uma nova extração com replay.

Avalie MERGE e compatibilidade com Unity Catalog e Serverless. Apresente diagnóstico, proposta, código completo e testes antes de alterar notebooks.
```

### PROMPT G07 — Silver

```text
Implemente as transformações Silver: padronização de nomes, tipagem, desaninhamento, tratamento de nulos, validação, deduplicação, integridade referencial e carga incremental.

Utilize MERGE/upsert quando adequado à granularidade e às chaves de negócio.

Defina explicitamente a regra determinística para resolver múltiplas linhas da mesma chave natural. Quando a seleção do registro mais recente for necessária, use uma janela como `row_number()` com ordenação completa e desempate estável; não dependa de `dropDuplicates` sem garantia de qual linha sobreviverá.

Garanta que reexecutar o mesmo lote não gere duplicidade e que uma nova extração seja processada conforme a regra incremental definida. Compare os resultados de execuções consecutivas para comprovar estabilidade.

Não altere Bronze, Gold ou Workflow sem autorização.
```

### PROMPT G08 — Gold

```text
Implemente o modelo analítico Gold aprovado.

Crie dimensões, fatos e/ou agregações necessárias para responder às perguntas de negócio. Documente granularidade, chaves, métricas, relacionamentos e regras de cálculo.

Inclua comentários de tabelas e colunas exigidos pelo FT03. Valide contagens, integridade e coerência dos resultados com Silver.

Apresente código completo e testes. Não invente resultados.
```

### PROMPT G09 — Delta Lake e Unity Catalog

```text
Analise e implemente os requisitos de governança e manutenção Delta.

Avalie DESCRIBE HISTORY, Time Travel, DESCRIBE DETAIL, tamanho e quantidade de arquivos, OPTIMIZE, retenção, VACUUM e comentários de tabelas e colunas.

Não execute VACUUM ou operação destrutiva sem autorização explícita. Não afirme que OPTIMIZE melhorou desempenho sem evidência comparável. Documente quando a operação não produzir compactação efetiva.
```

### PROMPT G10 — Workflow

```text
Configure o Workflow multi-task conforme a sequência aprovada: Ingestão → Bronze → Silver → Gold → Governança.

Valide caminhos dos notebooks, dependências, parâmetros, widgets, computação, concorrência e tratamento de falhas.

Se utilizar Databricks Asset Bundles, apresente os YAML completos. Valide a configuração antes do deploy. Não execute o Job completo sem autorização.
```

### PROMPT G11 — Auditoria final

```text
Realize auditoria somente de leitura do projeto, comparando workspace e arquivos com o documento oficial de requisitos.

Para cada requisito, classifique:
- ATENDIDO E COMPROVADO;
- IMPLEMENTADO, MAS NÃO COMPROVADO;
- PARCIALMENTE ATENDIDO;
- NÃO ATENDIDO.

Apresente evidências concretas: caminhos, notebooks, tabelas, consultas, histórico, Workflows e Run IDs.

Identifique riscos, limitações e pendências. Gere relatório Markdown. Não altere recursos durante a auditoria.
```

### PROMPT G12 — Documentação técnica

```text
Leia integralmente notebooks, módulos, configurações e resultados reais do projeto.

Gere ou atualize README principal, arquitetura, dicionário de dados, documentação das APIs, documentação dos notebooks, relatório técnico e matriz de requisitos.

Não declare como executado o que não tiver evidência. Não substitua documentação existente sem apresentar comparação e justificativa.
```

---

## 6. Prompts de documentação e publicação

### PROMPT C05 — Revisão do pacote GitHub

```text
Revise a estrutura local do projeto antes da publicação.

Verifique notebooks exportados, módulos Python, documentação, YAML e configurações, README, .gitignore, ausência de credenciais, ausência de dados brutos/temporários indevidos e consistência entre caminhos dos notebooks e Workflow.

Apresente a lista de arquivos esperados e encontrados. Não faça commit ou push.
```

### PROMPT G13 — Pacote final de entrega

```text
Com base no estado real do workspace, prepare a documentação final e os notebooks exportados para publicação no GitHub.

Preserve a estrutura e o histórico. Não inclua credenciais, dados brutos, arquivos temporários ou artefatos internos do workspace.

Confirme a correspondência entre notebooks exportados e notebooks executados. Apresente inventário, tamanho, quantidade e verificações realizadas.

Não afirme integridade sem executar a verificação correspondente.
```

### PROMPT C06 — Conferência final da entrega

```text
Compare o pacote final publicado com o documento oficial de requisitos.

Verifique se todos os requisitos obrigatórios têm implementação; se os que exigem execução possuem evidência; se notebooks publicados correspondem aos executados; se os caminhos do Workflow correspondem aos arquivos publicados; se a documentação descreve o estado real; se o repositório não contém credenciais; e se limitações e pendências estão declaradas.

Entregue matriz final de conformidade e conclusão sem superestimar o atendimento.
```

---

## 7. Aprendizado de APIs: sequência obrigatória

Para quem tem pouca experiência com APIs, não pule diretamente para o desenvolvimento do pipeline.

1. **Documentação:** localizar a documentação oficial e entender o endpoint.
2. **Requisição:** executar uma chamada GET pequena.
3. **Resposta:** verificar status HTTP e headers.
4. **JSON:** compreender objetos, arrays, tipos e campos opcionais.
5. **Parâmetros:** testar filtros, limites e intervalos.
6. **Paginação:** descobrir como obter todos os registros.
7. **Falhas:** testar timeout, erros HTTP e respostas inválidas.
8. **Granularidade:** identificar o que representa cada registro.
9. **Chaves:** definir como relacionar e deduplicar registros.
10. **Automação:** somente então implementar o cliente de ingestão.

### PROMPT DE APOIO — Explique este JSON

```text
Estou aprendendo a consumir APIs REST.

Analise o JSON que vou fornecer e explique estrutura geral, objetos, arrays, campos, tipos de dados, campos opcionais, possíveis identificadores, granularidade, problemas de qualidade e como transformar a resposta em DataFrame PySpark.

Não invente campos que não estejam no JSON. Explique como se eu precisasse defender tecnicamente essa estrutura diante de um instrutor.
```

---

## 8. Testes mínimos de aceite

Os testes devem refletir os requisitos oficiais e as decisões arquiteturais aprovadas.

| Camada | Testes sugeridos |
|---|---|
| APIs | Conexão, status, JSON, parâmetros, paginação, timeout e falhas. |
| Landing | Arquivos originais, identidade de lote, preservação, rastreabilidade, pareamento das fontes e teste de falha parcial sem persistência de lote incompleto. |
| Bronze | Schema, metadados, replay idempotente e novos lotes. |
| Silver | Tipagem, desaninhamento, nulos, deduplicação determinística por chave, repetibilidade da seleção, MERGE e integridade. |
| Gold | Granularidade, métricas, relacionamentos e perguntas de negócio. |
| Delta | Histórico, Time Travel, detalhe físico, otimização e retenção. |
| Unity Catalog | Comentários e metadados. |
| Workflow | Caminhos, parâmetros, dependências, execução e falhas. |
| GitHub | Arquivos, documentação, notebooks e ausência de credenciais. |

Para cada teste, registre: identificador, objetivo, pré-condições, procedimento, resultado esperado, resultado observado, evidência e status.

---

## 9. Estrutura sugerida do repositório

A estrutura final deve ser ajustada aos requisitos oficiais e à implementação real.

```text
nome-do-projeto/
├── README.md
├── .gitignore
├── databricks.yml
├── notebooks/
│   ├── 00_setup/
│   ├── 01_ingestion/
│   ├── 02_bronze/
│   ├── 03_silver/
│   ├── 04_gold/
│   └── 05_governance/
├── src/
│   ├── extraction/
│   ├── transformation/
│   └── quality/
├── workflows/
├── docs/
│   ├── requirements_matrix.md
│   ├── architecture/
│   ├── api_contracts/
│   ├── data_dictionary/
│   ├── evidence/
│   └── final_report.md
└── tests/
```

Não crie diretórios vazios apenas para reproduzir o modelo. Mantenha somente componentes com finalidade real.

---

## 10. Segurança, qualidade e preservação

1. Não publique tokens, senhas, chaves de API ou arquivos `.env`.
2. Utilize variáveis de ambiente ou mecanismos seguros de secrets, conforme a disponibilidade do ambiente.
3. Não grave credenciais em notebooks, logs ou README.
4. Não exclua dados Landing ou tabelas sem aprovação.
5. Não execute `VACUUM` sem compreender a retenção e os efeitos sobre Time Travel.
6. Não use `overwrite` indiscriminadamente em tabelas históricas.
7. Não confunda replay de um lote com nova extração.
8. Não defina chaves sem conhecer a granularidade.
9. Não declare sucesso com base apenas na existência do código.
10. Não invente resultados, métricas, evidências ou ganhos de desempenho.
11. Preserve versões anteriores antes de alterações relevantes.
12. Utilize commits pequenos e descritivos.
13. Revise `git status` e o diff antes de commit e push.
14. Confirme que os caminhos do Workflow correspondem aos notebooks publicados.
15. Documente limitações do Databricks Free Edition.

---

## 11. Critério de conclusão

O projeto somente deve ser considerado concluído quando:

- [ ] Todos os requisitos obrigatórios do documento oficial estiverem mapeados.
- [ ] Cada requisito estiver implementado ou tiver justificativa documentada.
- [ ] Os requisitos que exigem execução tiverem evidência.
- [ ] O pipeline tiver sido executado conforme o critério oficial.
- [ ] As tabelas finais apresentarem resultados coerentes.
- [ ] O Workflow estiver configurado corretamente.
- [ ] Os notebooks exportados corresponderem à versão executada.
- [ ] As documentações distinguirem resultados históricos, estado atual, limitações e testes não executados.
- [ ] Correções registrarem tanto a implementação quanto a evidência de validação.
- [ ] A documentação estiver atualizada.
- [ ] O repositório estiver publicado e acessível.
- [ ] Limitações e pendências estiverem declaradas.

Não utilize uma porcentagem de conclusão sem regra de cálculo explícita. Informe a situação requisito por requisito.

---

## 12. Referências oficiais

- Databricks Free Edition: https://www.databricks.com/product/free-edition
- Databricks Documentation: https://docs.databricks.com/
- Databricks Genie Code: https://docs.databricks.com/aws/en/genie/code
- Unity Catalog: https://docs.databricks.com/aws/en/data-governance/unity-catalog/
- Delta Lake: https://docs.databricks.com/aws/en/delta/
- Databricks Workflows: https://docs.databricks.com/aws/en/jobs/
- Databricks Asset Bundles: https://docs.databricks.com/aws/en/dev-tools/bundles/
- Python Requests: https://requests.readthedocs.io/
- Git: https://git-scm.com/doc
- GitHub Docs: https://docs.github.com/

Consulte a documentação correspondente à nuvem e à edição utilizadas. Recursos documentados para planos pagos ou outras nuvens podem não estar disponíveis no Databricks Free Edition.

---

## Encerramento

Este guia é um modelo de condução do projeto, não uma substituição do documento oficial do FT03.

O objetivo é que o estudante compreenda o que está construindo, consiga explicar as decisões técnicas e apresente evidências reais de cada requisito.

**Projeto de referência:** Open Water Analytics — https://github.com/Maycon47/Open-Water-Analytics-Databricks

Utilize o repositório como referência de arquitetura, organização e documentação. Desenvolva e valide seu próprio projeto, com suas próprias decisões, testes e evidências.

## 13. Lições técnicas consolidadas do projeto de referência

As práticas abaixo foram exercitadas no Open Water Analytics e devem ser avaliadas em outros projetos FT03 quando forem compatíveis com seus requisitos e fontes:

1. **Consistência de lotes com múltiplas fontes:** gere um único batch_id por execução lógica, extraia e valide todas as fontes antes da persistência e grave os envelopes pareados somente após sucesso completo. Teste explicitamente o cenário em que uma fonte responde e outra falha.
2. **Identidade e idempotência na Bronze:** diferencie replay do mesmo arquivo de uma nova extração com conteúdo igual. Use a identidade do arquivo/lote e a chave de negócio compatível com a granularidade; não use apenas hash do conteúdo como identidade da execução.
3. **Deduplicação determinística na Silver:** defina qual registro deve prevalecer por chave natural e implemente uma ordenação total e estável, por exemplo timestamp de ingestão seguido de um desempate por arquivo. `dropDuplicates` elimina duplicatas, mas não expressa, por si só, a regra de sobrevivência.
4. **Evidência antes de declarar conclusão:** registre Run IDs, status de cada tarefa, contagens por camada, integridade referencial, duplicidades, reconciliação Silver→Gold e resultado dos testes. Separe testes executados daqueles que permanecem pendentes.
5. **Governança sem exagerar resultados:** `OPTIMIZE` executado não significa necessariamente compactação efetiva; verifique o histórico e o número/tamanho dos arquivos antes de afirmar benefício. Não execute VACUUM sem decisão de retenção e avaliação do impacto sobre Time Travel.
6. **Documentação cronológica:** mantenha auditorias originais como fotografia do estado em que foram realizadas. Registre correções posteriores em adendos datados, com evidência e estado atual; não reescreva retrospectivamente o diagnóstico histórico.
7. **Versionamento e publicação:** compare os artefatos exportados com os notebooks efetivamente executados; publique código e documentação em commits identificáveis; depois sincronize o clone local e valide `git status`.

**Exemplo de referência:** no Open Water Analytics, a ingestão final foi validada no run `875368939937998` (30/12/2026, SUCCESS, 5/5 tarefas); a deduplicação Silver determinística foi validada por comparação `EXCEPT` bidirecional sem divergências. Consulte `RELATORIO_FINAL_FT03.md` e `relatorio_tecnico_ingestao_bronze_p1_p2.md` para as evidências e ressalvas específicas do projeto.
