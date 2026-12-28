# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 05 | Delta Lake & Unity Catalog Governance
# MAGIC **Objetivo:** demonstrar histórico, Time Travel, otimização e comentários no Unity Catalog.
# MAGIC **Estratégia:** consultar histórico, ler versão anterior quando existir e aplicar OPTIMIZE.
# MAGIC **Resultado esperado:** evidências de governança das tabelas Gold.

# COMMAND ----------

table = "open_water_analytics.gold.agg_weather_daily"
history = spark.sql(f"DESCRIBE HISTORY {table}")
display(history)

# COMMAND ----------

versions = [r["version"] for r in history.select("version").collect()]
if len(versions) > 1:
    previous = sorted(versions)[-2]
    display(spark.read.format("delta").option("versionAsOf",previous).table(table))
else:
    print("Ainda não existe versão anterior. Uma nova gravação será necessária para demonstrar Time Travel.")

# COMMAND ----------

spark.sql(f"OPTIMIZE {table}")
spark.sql(f"COMMENT ON TABLE {table} IS 'Agregado diário de previsão meteorológica por localidade de monitoramento USGS.'")
spark.sql(f"ALTER TABLE {table} ALTER COLUMN total_precipitation_mm COMMENT 'Precipitação horária prevista acumulada no dia, em milímetros.'")
display(spark.sql(f"DESCRIBE TABLE EXTENDED {table}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conclusão
# MAGIC Registre o histórico, versão consultada e resultado do OPTIMIZE. VACUUM não é executado automaticamente para não comprometer o Time Travel.

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Documentação das Colunas da Camada Gold
# MAGIC
# MAGIC ### Objetivo
# MAGIC Documentar as colunas da tabela `agg_weather_daily` no Unity Catalog, descrevendo o significado, a finalidade e a unidade de medida de cada atributo disponibilizado na camada Gold.
# MAGIC
# MAGIC ### Contexto
# MAGIC A documentação dos metadados é parte fundamental da governança de dados. Ela facilita a compreensão das estruturas analíticas, promove a padronização e permite que outros profissionais interpretem corretamente os dados disponibilizados.
# MAGIC
# MAGIC ### Estratégia
# MAGIC Utilizar comandos `ALTER TABLE ... ALTER COLUMN ... COMMENT` por meio de Spark SQL, aplicando descrições individuais às colunas da tabela `open_water_analytics.gold.agg_weather_daily`.
# MAGIC
# MAGIC ### Resultado esperado
# MAGIC Todas as colunas da tabela deverão apresentar descrições registradas no Unity Catalog, permitindo sua consulta por meio dos metadados da tabela.
# MAGIC

# COMMAND ----------


# Define a tabela Gold que receberá a documentação
table = "open_water_analytics.gold.agg_weather_daily"

# Dicionário com os nomes das colunas e suas respectivas descrições
comments = {
    "location_id": "Identificador da localidade de monitoramento.",
    "forecast_date": "Data de referência da previsão meteorológica.",
    "avg_temperature_c": "Temperatura média prevista em graus Celsius.",
    "avg_relative_humidity_pct": "Umidade relativa média prevista em percentual.",
    "avg_wind_speed_kmh": "Velocidade média do vento prevista em km/h.",
    "hours_with_precipitation": "Quantidade de horas com precipitação prevista."
}

# Percorre o dicionário e registra os comentários no Unity Catalog
for column, comment in comments.items():
    spark.sql(f"""
        ALTER TABLE {table}
        ALTER COLUMN {column}
        COMMENT '{comment}'
    """)

# Confirma a conclusão da operação
print("Documentação das colunas Gold concluída.")

# Consulta os metadados para verificar os comentários aplicados
display(spark.sql(f"DESCRIBE TABLE {table}"))


# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Conclusão
# MAGIC
# MAGIC A documentação das colunas da tabela `agg_weather_daily` foi implementada utilizando comandos Spark SQL integrados ao Unity Catalog.
# MAGIC
# MAGIC A operação registra descrições individuais para cada atributo da tabela, incluindo identificadores, datas e métricas meteorológicas, facilitando a interpretação e o consumo dos dados da camada Gold.
# MAGIC
# MAGIC ### Validação
# MAGIC A consulta `DESCRIBE TABLE` permite verificar os comentários registrados nos metadados de cada coluna.
# MAGIC
# MAGIC ### Resultado
# MAGIC A documentação técnica das colunas da tabela `agg_weather_daily` foi preparada para atender aos requisitos de governança do projeto.
# MAGIC
# MAGIC A conclusão definitiva desta etapa depende da execução bem-sucedida do código e da confirmação dos comentários nos metadados.
# MAGIC
