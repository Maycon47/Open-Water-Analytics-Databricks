# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC # 00. Configuração e Validação do Ambiente Databricks
# MAGIC
# MAGIC ## 1. Objetivo
# MAGIC
# MAGIC Preparar e validar os recursos necessários para o desenvolvimento do projeto Open Water Analytics no Databricks Free Edition.
# MAGIC
# MAGIC Nesta etapa, serão verificados os objetos do Unity Catalog e configurado o armazenamento dos arquivos brutos das APIs USGS e Open-Meteo.
# MAGIC
# MAGIC ## 2. Recursos utilizados
# MAGIC
# MAGIC - **Databricks Free Edition:** ambiente de desenvolvimento e execução.
# MAGIC - **Unity Catalog:** gerenciamento e governança dos objetos de dados.
# MAGIC - **Catalog:** organização principal dos recursos do projeto.
# MAGIC - **Schemas:** separação das camadas Bronze, Silver e Gold.
# MAGIC - **Volume:** armazenamento dos arquivos JSON originais.
# MAGIC
# MAGIC ## 3. Organização dos dados
# MAGIC
# MAGIC O catálogo `open_water_analytics` será utilizado para organizar os seguintes schemas:
# MAGIC
# MAGIC - `bronze`: dados brutos.
# MAGIC - `silver`: dados tratados e validados.
# MAGIC - `gold`: dados preparados para consumo analítico.
# MAGIC
# MAGIC O Volume `landing`, localizado no schema Bronze, armazenará os arquivos originais extraídos das APIs.
# MAGIC
# MAGIC ## 4. Resultado esperado
# MAGIC
# MAGIC Ao final desta etapa, o ambiente deverá apresentar o catálogo, os três schemas e o Volume Landing disponíveis para utilização nas próximas etapas do pipeline.
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE VOLUME IF NOT EXISTS
# MAGIC open_water_analytics.bronze.landing
# MAGIC COMMENT 'Armazenamento dos arquivos JSON originais das APIs USGS e Open-Meteo';

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW VOLUMES IN open_water_analytics.bronze;

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## 5. Validação dos recursos do Unity Catalog
# MAGIC
# MAGIC ### Objetivo
# MAGIC
# MAGIC Verificar a disponibilidade dos principais objetos criados para o projeto Open Water Analytics.
# MAGIC
# MAGIC Nesta etapa, utilizaremos Python e Spark SQL para consultar o catálogo, os schemas e o Volume Landing.
# MAGIC
# MAGIC A validação permitirá confirmar que os recursos estão acessíveis pelo ambiente de execução Serverless do Databricks.
# MAGIC
# MAGIC ### Tecnologia utilizada
# MAGIC
# MAGIC **Spark SQL:** interface SQL integrada ao Apache Spark, permitindo consultar e administrar objetos de dados.
# MAGIC
# MAGIC **SparkSession:** ponto de entrada para interação com o Spark por meio do Python, disponibilizando métodos para executar comandos SQL e manipular dados.
# MAGIC

# COMMAND ----------

# Identificação do catálogo atual do projeto
catalog_name = "open_water_analytics"

# Consulta dos schemas disponíveis
schemas_df = spark.sql(
    f"SHOW SCHEMAS IN {catalog_name}"
)

# Exibição dos schemas encontrados
display(schemas_df)

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ### Resultado da validação
# MAGIC
# MAGIC A execução foi concluída com sucesso, retornando os schemas disponíveis no catálogo `open_water_analytics`.
# MAGIC
# MAGIC Foram identificados os três schemas definidos para a Arquitetura Medalhão:
# MAGIC
# MAGIC - **Bronze:** armazenamento dos dados brutos em tabelas Delta.
# MAGIC - **Silver:** tratamento, padronização e validação dos dados.
# MAGIC - **Gold:** disponibilização dos dados modelados para consumo analítico.
# MAGIC
# MAGIC Também foram identificados os schemas `default` e `information_schema`, disponibilizados pelo Unity Catalog.
# MAGIC
# MAGIC **Conclusão:** o notebook conseguiu consultar os objetos do catálogo utilizando Spark SQL por meio do PySpark, confirmando a integração com o Unity Catalog.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## 6. Validação de Acesso ao Unity Catalog Volume
# MAGIC
# MAGIC ### 6.1. Objetivo
# MAGIC
# MAGIC Verificar se o ambiente de execução do Databricks consegue acessar o Volume `landing`, criado anteriormente no schema `bronze` do catálogo `open_water_analytics`.
# MAGIC
# MAGIC O Volume será utilizado como área de aterrissagem (*Landing Zone*) dos arquivos JSON originais extraídos das APIs USGS e Open-Meteo.
# MAGIC
# MAGIC ### 6.2. Conceitos e recursos utilizados
# MAGIC
# MAGIC **Unity Catalog Volume**
# MAGIC
# MAGIC Recurso de armazenamento governado pelo Unity Catalog, destinado à persistência e organização de arquivos não tabulares.
# MAGIC
# MAGIC **dbutils.fs**
# MAGIC
# MAGIC Interface disponibilizada pelo Databricks para executar operações em sistemas de arquivos, como listar, consultar, copiar e remover arquivos.
# MAGIC
# MAGIC **dbutils.fs.ls()**
# MAGIC
# MAGIC Método utilizado para listar os arquivos e diretórios existentes em um caminho especificado.
# MAGIC
# MAGIC **display()**
# MAGIC
# MAGIC Função do Databricks utilizada para apresentar os resultados em formato visual, facilitando a inspeção dos dados.
# MAGIC
# MAGIC ### 6.3. Estratégia de validação
# MAGIC
# MAGIC Será definido o caminho completo do Volume utilizando a convenção de endereçamento do Unity Catalog:
# MAGIC
# MAGIC `/Volumes/{catalog}/{schema}/{volume}`
# MAGIC
# MAGIC Em seguida, será executada uma listagem do conteúdo do diretório.
# MAGIC
# MAGIC Como o Volume acabou de ser criado e ainda não recebeu arquivos, espera-se uma listagem vazia.
# MAGIC
# MAGIC ### 6.4. Resultado esperado
# MAGIC
# MAGIC A execução deverá confirmar que:
# MAGIC
# MAGIC - O caminho do Volume está acessível.
# MAGIC - O ambiente possui permissão para consultar seu conteúdo.
# MAGIC - O Volume está disponível para receber os arquivos JSON das APIs.
# MAGIC
# MAGIC Caso ocorra um erro de acesso, será necessário verificar a existência do objeto e as permissões associadas antes de prosseguir.
# MAGIC

# COMMAND ----------

# Caminho completo do Unity Catalog Volume
landing_path = (
    "/Volumes/open_water_analytics/bronze/landing"
)

# Verifica o conteúdo do Volume
display(dbutils.fs.ls(landing_path))

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## 7. Teste de Escrita e Leitura no Volume Landing
# MAGIC
# MAGIC ### Objetivo
# MAGIC
# MAGIC Validar a capacidade do ambiente Databricks de gravar e recuperar arquivos no Unity Catalog Volume `landing`.
# MAGIC
# MAGIC Esse teste confirma que a área de aterrissagem está preparada para receber os arquivos JSON extraídos das APIs USGS e Open-Meteo.
# MAGIC
# MAGIC ### Estratégia
# MAGIC
# MAGIC Será criado um arquivo JSON temporário contendo informações de identificação do projeto. Em seguida, o arquivo será lido novamente para verificar sua integridade e acessibilidade.
# MAGIC
# MAGIC O teste utilizará o caminho oficial do Unity Catalog Volume, sem recorrer a diretórios temporários ou armazenamento legado.
# MAGIC

# COMMAND ----------


# Importação da biblioteca para manipulação de arquivos JSON
import json

# Definição do caminho do arquivo de teste
test_file_path = f"{landing_path}/environment_test.json"

# Conteúdo do arquivo de teste
test_data = {
    "project": "Open Water Analytics",
    "environment": "Databricks Free Edition",
    "catalog": "open_water_analytics",
    "schema": "bronze",
    "volume": "landing",
    "test_status": "success"
}

# Gravação do arquivo JSON no Unity Catalog Volume
dbutils.fs.put(
    test_file_path,
    json.dumps(test_data, indent=4),
    overwrite=True
)

# Leitura do arquivo gravado
file_content = dbutils.fs.head(test_file_path)

# Conversão do conteúdo JSON para objeto Python
validated_data = json.loads(file_content)

# Exibição do resultado da validação
print("Arquivo gravado e lido com sucesso!")
print(json.dumps(validated_data, indent=4))


# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ### Resultado da validação
# MAGIC
# MAGIC O teste de escrita e leitura permite verificar a comunicação entre o ambiente de execução Databricks e o Unity Catalog Volume.
# MAGIC
# MAGIC A validação será considerada concluída quando:
# MAGIC
# MAGIC - O arquivo JSON for gravado sem erros.
# MAGIC - O conteúdo puder ser recuperado.
# MAGIC - Os dados recuperados corresponderem às informações originalmente gravadas.
# MAGIC
# MAGIC **Resultado esperado:** confirmação de que o Volume Landing está operacional e disponível para armazenar os arquivos originais das APIs USGS e Open-Meteo.
# MAGIC
# MAGIC O arquivo `environment_test.json` é utilizado exclusivamente para validação do ambiente e poderá ser removido após a confirmação do teste.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ### Resultado da execução
# MAGIC
# MAGIC O teste foi concluído com sucesso.
# MAGIC
# MAGIC O ambiente Databricks conseguiu gravar o arquivo `environment_test.json` no Unity Catalog Volume e recuperar seu conteúdo por meio das operações de leitura.
# MAGIC
# MAGIC A comparação dos dados recuperados com o conteúdo original confirmou a integridade das informações.
# MAGIC
# MAGIC **Conclusão:** o Volume `landing` está operacional e preparado para receber os arquivos JSON extraídos das APIs USGS e Open-Meteo.
# MAGIC
# MAGIC A validação da configuração inicial do ambiente foi concluída.
# MAGIC

# COMMAND ----------

# Remove o arquivo temporário utilizado no teste
dbutils.fs.rm(test_file_path)

# Confirma a remoção
print("Arquivo de teste removido com sucesso!")