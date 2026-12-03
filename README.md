# Proyecto Final Práctico Big Data · Arquitectura Medallion Polyglot en Microsoft Fabric

**Caso práctico:** *Iberian Cloud Logistics & E-Commerce S.L.*, plantilla `Caso_Practico_Medallion_Polyglot_v3`, adaptada de Azure Databricks a **Microsoft Fabric** (cuenta Trial de 60 días).

**Stack:** Fabric Runtime 1.3 (Spark 3.5 · Scala 2.12 · Delta Lake 3.2) · Lakehouse en OneLake · PySpark · Scala `Dataset[T]` · Spark SQL · Power BI **Direct Lake**.

| Capa | Lenguaje | Resultado |
|---|---|---|
| Landing (Files) | Python | 2 ficheros JSON Lines **ensuciados a propósito** (178 clientes, 890 pedidos) |
| Bronze | PySpark | `bronze_customers`, `bronze_orders_shipments` + auditoría `audit_bronze_quality` |
| Silver | **Scala `Dataset[T]`** | `silver_customers` (130), `silver_orders_shipments` (521), `silver_pipeline_stats` |
| Gold | PySpark | `gold_dm_sales_performance`, `gold_dm_logistics_sla`, `gold_dm_customer_360_rfm` + `gold_dq_layer_funnel` |
| Consumo | Spark SQL + Power BI | 4 preguntas de negocio, `OPTIMIZE ZORDER BY`, modelo Direct Lake y dashboard de 4 páginas |

---

## Índice

1. [Entregables y estructura del repositorio](#1-entregables-y-estructura-del-repositorio)
2. [Adaptación Azure Databricks → Microsoft Fabric](#2-adaptación-azure-databricks--microsoft-fabric)
3. [Arquitectura](#3-arquitectura)
4. [Entorno: sesión Spark con 1 Driver + 2 Executors](#4-entorno-sesión-spark-con-1-driver--2-executors)
5. [Datos sucios a propósito (Landing)](#5-datos-sucios-a-propósito-landing)
6. [Capa Bronze y auditoría de calidad](#6-capa-bronze-y-auditoría-de-calidad)
7. [Capa Silver en Scala `Dataset[T]`](#7-capa-silver-en-scala-datasett)
8. [Capa Gold: 3 datamarts](#8-capa-gold-3-datamarts)
9. [Preguntas de negocio (Spark SQL) y optimización Delta](#9-preguntas-de-negocio-spark-sql-y-optimización-delta)
10. [Dashboard Power BI (Direct Lake)](#10-dashboard-power-bi-direct-lake)
11. [Problemas encontrados y soluciones](#11-problemas-encontrados-y-soluciones)
12. [Cómo reproducirlo](#12-cómo-reproducirlo)
13. [Conclusiones](#13-conclusiones)

---

## 1. Entregables y estructura del repositorio

```
├── README.md                                   ← este documento (informe del proyecto)
├── README.pdf                                  ← el mismo informe exportado a PDF
├── notebooks/
│   ├── 01_Medallion_Polyglot_Fabric.ipynb      ← pipeline completo, EJECUTADO en Fabric (con salidas)
│   └── 02_Deploy_PowerBI_DirectLake.ipynb      ← despliegue por API del modelo Direct Lake y del informe
├── images/                                     ← evidencias (capturas 01–18)
└── powerbi/
    ├── Iberian_Logistics.pbip                  ← proyecto Power BI (abrir con Power BI Desktop)
    ├── Iberian_Logistics.SemanticModel/        ← modelo semántico en TMDL
    ├── Iberian_Logistics.Report/               ← informe en formato PBIR (4 páginas)
    ├── local_data/                             ← tablas Gold en CSV + script que las regenera
    └── README.md                               ← instrucciones del proyecto Power BI
```

Elementos creados en el área de trabajo de Fabric `WS_Iberian_Logistics_Medallion`:

![Área de trabajo de Fabric](images/01_workspace.png)

| Elemento | Tipo |
|---|---|
| `lh_iberian_logistics` | Lakehouse (con esquemas, `dbo`) + SQL analytics endpoint automático |
| `NB_Medallion_Polyglot_Fabric` | Notebook del pipeline (fichero `notebooks/01_...`) |
| `02_Deploy_PowerBI_DirectLake` | Notebook de despliegue de Power BI |
| `SM_Iberian_Logistics` | Modelo semántico Direct Lake |
| `RPT_Iberian_Logistics_Dashboard` | Informe Power BI de 4 páginas |

---

## 2. Adaptación Azure Databricks → Microsoft Fabric

La plantilla está escrita para Azure Databricks (clúster multi-node, `hive_metastore`, DBFS y conector de Power BI Desktop con token). Esta es la equivalencia aplicada en Fabric:

| Enunciado (Databricks) | Implementación en Microsoft Fabric |
|---|---|
| Clúster Multi-Node 1 Driver + 2 Workers | Starter Pool + `%%configure` con `numExecutors: 2`, 4 cores por executor y `dynamicAllocation` desactivado |
| `%python` / `%scala` / `%sql` | Magics de celda `%%pyspark` (por defecto), `%%spark` (Scala) y `%%sql` |
| DBFS `dbfs:/tmp/...` | Sección **Files** del Lakehouse en OneLake (`Files/iberian_logistics_polyglot/landing_json`) |
| `hive_metastore.iberian_logistics_db` | Lakehouse `lh_iberian_logistics`, esquema `dbo`, tablas Delta gestionadas |
| `dbutils.fs` | `notebookutils.fs` |
| Spark UI → Executors | `statusTracker().getExecutorInfos()` desde el notebook + Monitor de Fabric |
| Power BI Desktop + conector Databricks (PAT) | Modelo semántico **Direct Lake** creado por API REST con la identidad del usuario (sin tokens ni copias de datos) |
| `OPTIMIZE ... ZORDER BY` | Igual, más escritura **V-Order** activada por defecto en Fabric |

---

## 3. Arquitectura

```
 Landing (Files, JSON Lines sucios)
        │  PySpark · PERMISSIVE + _corrupt_record · _ingestion_timestamp · _source_file
        ▼
 BRONZE  bronze_customers · bronze_orders_shipments      ──► audit_bronze_quality (24 controles)
        │  Scala Dataset[T] · case classes · SilverRules (filter → map → dropDuplicates → joinWith)
        ▼
 SILVER  silver_customers · silver_orders_shipments      ──► silver_pipeline_stats (embudo)
        │  PySpark · agregaciones, percentiles, RFM
        ▼
 GOLD    gold_dm_sales_performance · gold_dm_logistics_sla · gold_dm_customer_360_rfm · gold_dq_layer_funnel
        │  Spark SQL (4 preguntas) · OPTIMIZE ZORDER BY
        ▼
 SQL analytics endpoint ──► Modelo semántico Direct Lake (TMDL, 17 medidas DAX) ──► Informe PBIR (4 páginas)
```

Todas las tablas son Delta gestionadas en `Tables/dbo` del Lakehouse:

![Lakehouse: tablas Bronze, Silver y Gold y la carpeta de landing](images/02_lakehouse_tablas.png)

---

## 4. Entorno: sesión Spark con 1 Driver + 2 Executors

La celda `%%configure` fija la sesión en **1 Driver + 2 Executors de 4 cores** sin autoescalado. La celda `PASO 0.2` comprueba:

| Métrica | Valor |
|---|---|
| Versión Spark | 3.5.5.5.4 (Fabric Runtime 1.3) |
| `sc.defaultParallelism` | **8** (2 executors × 4 cores) |
| Particiones shuffle SQL | 200 |
| Procesos JVM | **3** (driver + 2 executors) |
| Reparto de prueba | 10.000 registros en 8 particiones de 1.250 |

![Sesión Spark: 3 JVM (driver + 2 executors) y reparto de particiones](images/03_sesion_spark_driver_2_executors.png)

> **Nota:** en la capacidad Trial (F-SKU de prueba), el Starter Pool de Fabric colocó las 3 JVM (driver y los 2 executors) en el **mismo nodo** `vm-a4798108` (puertos distintos). Por eso las 8 particiones aparecen con el mismo hostname. El paralelismo es real: 8 tareas concurrentes repartidas entre los 2 executors. La diferencia con Databricks es solo de ubicación física.

---

## 5. Datos sucios a propósito (Landing)

Además de la suciedad de la plantilla original (167 clientes y 853 pedidos), el generador **añade suciedad extra** para que la limpieza de cada capa se note. El resultado son **178 líneas de clientes y 890 de pedidos**.

| Tipo de suciedad | Clientes | Pedidos |
|---|---|---|
| Duplicados exactos | cada 12º cliente | cada 15º pedido |
| "Casi duplicados" (misma clave con otro formato: `cust-0025 `, `ord-00022`) | cada 25º cliente | cada 22º pedido |
| Claves nulas o vacías | 5 `null` + 3 `""` | cada 30º pedido sin cliente |
| Valores fuera de rango | edad `-10`, `999`, `null` | cantidad `-3` y `0`, precio `-99.99`, outlier `45999`, coste de envío negativo/nulo |
| Emails inválidos | sin `@`, vacíos, MAYÚSCULAS con espacios | – |
| Texto inconsistente | `" madrid"`, `MÁLAGA`, `Malaga`, segmentos `" vip "`, `basico` | `ELECTRONICA `, `hogar`, `expressiberia`, `Eco Logix`, `delivered `, `Cancelled` |
| Fechas en varios formatos o imposibles | `dd/MM/yyyy`, `yyyy/MM/dd` | `dd/MM/yyyy`, `2026/13/45` |
| Plazos nulos | – | `actual_delivery_days` nulo (se imputa), `promised_delivery_days` nulo (se descarta) |
| Líneas JSON corruptas | 2 | 1 |
| Integridad referencial | – | pedidos de clientes inexistentes `CUST-0151..0160` |

![Landing: ficheros JSON sucios generados en OneLake](images/04_landing_json_sucio.png)

---

## 6. Capa Bronze y auditoría de calidad

**Bronze (PySpark):**
- Lectura `PERMISSIVE`: las líneas corruptas se conservan en `_corrupt_record` y en Bronze **no se pierde ningún registro**.
- Columnas de auditoría `_ingestion_timestamp` y `_source_file` (`_metadata.file_path`).
- `repartition(4)` antes de escribir en Delta (`overwrite`).

![Ingesta Bronze](images/05_bronze_ingesta.png)

**Auditoría (`audit_bronze_quality`).** Se cuentan las filas sucias de cada tabla Bronze y el resultado se guarda como tabla para el dashboard:

| Control | Clientes | | Control | Pedidos |
|---|---:|---|---|---:|
| Total filas Bronze | 178 | | Total filas Bronze | 890 |
| Registros JSON corruptos | 2 | | Registros JSON corruptos | 1 |
| `customer_id` nulo o vacío | 8 | | `customer_id` nulo o vacío | 54 |
| Edad nula o fuera de [18,100] | 24 | | Cantidad ≤ 0 | 75 |
| Email inválido | 17 | | Precio ≤ 0 o > 5.000 | 43 |
| Segmento nulo o no estándar | 120 | | Coste de envío nulo o negativo | 60 |
| Ciudad no canónica | 24 | | Plazo prometido nulo | 40 |
| Fecha no ISO | 19 | | Días reales nulos (imputables) | 27 |
| Clave con espacios/minúsculas | 13 | | Fecha no ISO o imposible | 133 |
| Duplicados exactos | 18 | | Categoría/operador/estado no canónico | 548 |
| Duplicados de clave normalizada | 18 | | Duplicados exactos | 53 |
| | | | Duplicados de clave normalizada | 89 |
| | | | Clientes inexistentes (huérfanos) | 46 |

![Auditoría de calidad en Bronze](images/06_auditoria_calidad_bronze.png)

---

## 7. Capa Silver en Scala `Dataset[T]`

La limpieza se hace en **Scala con tipado fuerte**:

- **Contratos de datos:** `case class` `CustomerRaw`, `CustomerSilver`, `OrderRaw` y `OrderSilver`.
- **Reglas:** en `object SilverRules extends Serializable`.
- **Funciones con nombre:** `FilterFunction` y `MapFunction` serializables que se envían a los executors.

**Reglas de clientes**
- Se descartan `customer_id` nulos o vacíos y edades nulas o fuera de `[18, 100]`.
- Clave normalizada (`trim` + mayúsculas).
- Nombre con espacios normalizados y *Title Case*.
- Ciudad contra un catálogo canónico con tildes.
- `segment` → `VIP` / `BASICO` / `ESTANDAR` (nulo → `ESTANDAR`).
- Email en minúsculas; si no contiene `@` → `null`.
- Fecha parseada con 4 formatos admitidos en modo estricto.

**Reglas de pedidos**
- Se descartan:
  - IDs nulos
  - `quantity ≤ 0`
  - `unit_price ≤ 0` o `> 5.000` (outlier)
  - coste de envío nulo o negativo
  - plazo prometido nulo
  - fechas no parseables
- Si `actual_delivery_days` es nulo, se imputa `promised_delivery_days`.
- Se calculan `gross_amount`, `total_order_value`, `delay_days` e `is_on_time`.
- Se normalizan categoría, operador y estado.

**Flujo:** `filter` → `map` → `dropDuplicates` (después de normalizar, así se detectan los "casi duplicados") → `joinWith` contra `silver_customers` (integridad referencial).

| Etapa | Clientes | Pedidos |
|---|---:|---:|
| 1. Bronze (raw) | 178 | 890 |
| 2. Reglas de calidad | 144 | 679 |
| 3. Deduplicado | 130 | 649 |
| 4. Integridad referencial | **130** | **521** |

![Silver en Scala: embudo de registros por etapa](images/07_silver_scala_datasets.png)

---

## 8. Capa Gold: 3 datamarts

| Datamart | Grano | Métricas | Filas |
|---|---|---|---:|
| `gold_dm_sales_performance` | `year_month` × `city` × `segment` × `product_category` (sin `CANCELLED`) | pedidos, unidades, ingresos brutos, facturación, ticket medio | 297 |
| `gold_dm_logistics_sla` | `carrier` × `city` × `delivery_status` | envíos, envíos a tiempo, plazos medios, retraso medio, % SLA, coste medio de envío | 107 |
| `gold_dm_customer_360_rfm` | cliente (incluye clientes sin compras) | frecuencia, LTV, ticket medio, último pedido, recencia, % entregas a tiempo, `rfm_tier` | 130 |
| `gold_dq_layer_funnel` *(extra)* | entidad × etapa | registros por etapa del pipeline | 8 |

**Segmentación RFM.** La recencia se mide contra la **fecha de corte del dataset** (último pedido + 1 día = 2026-10-09), así el resultado es reproducible. Los umbrales son el percentil 75 de frecuencia (≥ 4 pedidos) y de LTV (≥ 5.487,74 €):

| Segmento | Regla |
|---|---|
| **Champion** | recencia ≤ 45 días y frecuencia y LTV ≥ P75 |
| **At Risk / Churn** | recencia ≥ 90 días o sin compras |
| **Loyal High-Value** | LTV o frecuencia ≥ P75 |
| **Regular** | resto |

![Capa Gold](images/08_gold_datamarts.png)

---

## 9. Preguntas de negocio (Spark SQL) y optimización Delta

### Pregunta 1: Top 5 combinaciones Ciudad + Categoría por facturación

| Ciudad | Categoría | Facturación (€) | Pedidos | Ticket medio (€) |
|---|---|---:|---:|---:|
| Bilbao | Moda | 30.258,26 | 21 | 1.440,87 |
| Barcelona | Deportes | 28.070,93 | 17 | 1.651,23 |
| Sevilla | Electrónica | 25.949,53 | 17 | 1.526,44 |
| Sevilla | Deportes | 23.728,06 | 18 | 1.318,23 |
| Barcelona | Alimentación | 23.195,14 | 19 | 1.220,80 |

![Pregunta 1](images/09_q1_top_ciudad_categoria.png)

### Pregunta 2: Operador con peor % SLA On-Time en envíos entregados

| Operador | Envíos entregados | % SLA On-Time | Retraso medio (días) |
|---|---:|---:|---:|
| **RápidoSur** | 51 | **47,06 %** | **1,24** |
| TransNorte | 47 | 57,45 % | 0,85 |
| ExpressIberia | 33 | 60,61 % | 0,85 |
| EcoLogix | 34 | 73,53 % | 0,29 |

**Respuesta:** **RápidoSur** es el operador con peor cumplimiento: entrega a tiempo menos de la mitad de sus envíos, con 1,24 días de retraso medio. Es además el operador con más envíos entregados. EcoLogix es el mejor (73,5 %).

![Pregunta 2](images/10_q2_sla_operadores.png)

### Pregunta 3: Clientes y LTV acumulado por segmento RFM

| Segmento RFM | Clientes | % clientes | LTV acumulado (€) | % LTV |
|---|---:|---:|---:|---:|
| At Risk / Churn | 51 | 39,23 % | 145.519,71 | 29,90 % |
| Loyal High-Value | 27 | 20,77 % | 131.081,41 | 26,93 % |
| Regular | 40 | 30,77 % | 113.998,64 | 23,42 % |
| Champion | 12 | 9,23 % | 96.100,13 | 19,75 % |

**Lectura:** el 39 % de la cartera está en riesgo de abandono y concentra casi el 30 % del valor histórico, lo que justifica una campaña de reactivación. Los 12 *Champions* (9 % de los clientes) aportan casi el 20 % del LTV.

![Pregunta 3](images/11_q3_rfm_tiers.png)

### Pregunta 4: % de registros de Bronze descartados al pasar a Silver

| Entidad | Filas Bronze | Filas Silver | Descartadas | % descartado |
|---|---:|---:|---:|---:|
| customers | 178 | 130 | 48 | **26,97 %** |
| orders_shipments | 890 | 521 | 369 | **41,46 %** |

![Pregunta 4](images/12_q4_descartes_bronze_silver.png)

### Optimización Delta

`OPTIMIZE ... ZORDER BY` sobre las 3 tablas Gold:
- `(year_month, city)` en ventas
- `(carrier, city)` en SLA
- `(rfm_tier, city)` en RFM

La operación compacta los ficheros Parquet que escribieron los 2 executors. El notebook incluye además `DESCRIBE HISTORY` (time travel) como evidencia de las versiones Delta.

![OPTIMIZE ZORDER BY](images/13_optimize_zorder.png)

---

## 10. Dashboard Power BI (Direct Lake)

En Fabric no hace falta Power BI Desktop ni un token personal. El notebook `02_Deploy_PowerBI_DirectLake` usa la **API REST de Fabric** (`sempy.fabric.FabricRestClient`, autenticado con la identidad del usuario) y hace 4 cosas:

1. **Sincroniza** los metadatos del SQL analytics endpoint (`refreshMetadata`) para que vea las tablas Gold recién recreadas.
2. Crea el **modelo semántico Direct Lake** `SM_Iberian_Logistics` a partir de una definición **TMDL**:
   - 5 tablas, 17 medidas DAX.
   - Las medias se ponderan con `SUMX`; por ejemplo, `% SLA On-Time = DIVIDE([Envíos a Tiempo], [Envíos])`.
   - Después hace el *framing* (refresh).
3. Valida el modelo con una consulta DAX.
4. Crea el **informe** `RPT_Iberian_Logistics_Dashboard` a partir de una definición **PBIR**.

![Despliegue del modelo y validación DAX](images/14_powerbi_deploy_modelo_dax.png)

La validación DAX cuadra con Spark SQL:
- Facturación total: **486.699,89 €**
- Pedidos no cancelados: **383**
- % SLA On-Time global: **58,9 %**
- Clientes: **130**

El dashboard tiene **4 páginas**. Las 3 que pide el enunciado más una de calidad del dato. Todas incluyen segmentadores (ciudad, segmento, operador, estado, segmento RFM).

**1. Comercial · Ventas:**
- KPIs: facturación, pedidos, unidades y ticket medio.
- Evolución mensual de la facturación.
- Facturación por ciudad, por categoría y por segmento.

![Dashboard: Comercial](images/15_dashboard_p1_comercial.png)

**2. Operaciones · SLA Logístico:**
- KPIs: envíos, % SLA, retraso medio y coste medio de envío.
- % SLA por operador.
- Envíos por estado.
- Detalle operador × ciudad.

![Dashboard: Operaciones SLA](images/16_dashboard_p2_operaciones_sla.png)

**3. Fidelización · Customer 360 RFM:**
- KPIs: clientes, LTV total y medio, recencia media.
- Distribución de clientes y de LTV por segmento RFM.
- LTV medio por ciudad.
- Ranking de clientes.

![Dashboard: Fidelización RFM](images/17_dashboard_p3_fidelizacion_rfm.png)

**4. Calidad del Dato:**
- Embudo de registros por etapa (Bronze → Silver).
- Incidencias de calidad detectadas en Bronze por tipo.

![Dashboard: Calidad del dato](images/18_dashboard_p4_calidad_dato.png)

**Versión para Power BI Desktop.** La carpeta [`powerbi/`](powerbi/) contiene el mismo informe como proyecto **PBIP** (TMDL + PBIR) en modo **Import**. Los datos Gold van incrustados, así que se abre sin acceso a Fabric. Basta con abrir `Iberian_Logistics.pbip` y pulsar *Actualizar ahora*. Sus cifras son idénticas a las de Fabric (486.699,89 € · 383 pedidos · 2.077 unidades). Ver [`powerbi/README.md`](powerbi/README.md).

---

## 11. Problemas encontrados y soluciones

| Problema | Causa | Solución |
|---|---|---|
| `NoClassDefFoundError: Could not initialize class $default_...` en los executors | Fabric Runtime 2.0 (Spark 4.1 / Scala 2.13) no inicializa en los executors las clases definidas en el REPL de Scala | Cambiar el área de trabajo a **Runtime 1.3** (Spark 3.5 / Scala 2.12): *Configuración del área de trabajo → Spark → Entorno* |
| `Unable to generate an encoder for inner class $default_CustomerRaw` | En el REPL de Fabric las `case class` son clases internas y el encoder necesita su instancia externa | Registrar el `$outer` real de cada clase con `OuterScopes.addOuterScope` (helper `registerOuter`) |
| `ClassCastException: SerializedLambda → Function1` | Las lambdas de Scala definidas en el REPL no se deserializan en los executors | Usar clases con nombre `FilterFunction` / `MapFunction` y `Encoders.product[T]` |
| `Task not serializable` (`DateTimeFormatter`) | `SilverRules` contenía un campo no serializable | Declararlo `@transient private lazy val` |
| `Py4JError` en `getExecutorMemoryStatus().keySet().toArray` | API Scala no accesible así desde Py4J | Usar `sc._jsc.sc().statusTracker().getExecutorInfos()` |
| Refresh del modelo Direct Lake fallido: `Invalid object name 'dbo.gold_dm_sales_performance'` | El SQL analytics endpoint aún no había sincronizado las tablas recién recreadas | Llamar a `POST /sqlEndpoints/{id}/refreshMetadata` antes del refresh del modelo (añadido al notebook 02) |

---

## 12. Cómo reproducirlo

1. **Fabric:**
   1. Crea un área de trabajo con capacidad Trial.
   2. En *Configuración del área de trabajo → Ingeniería de datos/Ciencia → Configuración de Spark → Entorno*, selecciona **Runtime 1.3**.
   3. Crea un Lakehouse `lh_iberian_logistics` con esquemas.
2. **Importa** los dos notebooks de [`notebooks/`](notebooks/) (*Importar → Cuaderno → Desde este equipo*) y asocia `lh_iberian_logistics` como Lakehouse predeterminado.
3. Ejecuta **`01_Medallion_Polyglot_Fabric`** con *Ejecutar todo*. Genera los datos, Bronze, auditoría, Silver (Scala), Gold, las 4 preguntas y el `OPTIMIZE`.
4. Ejecuta **`02_Deploy_PowerBI_DirectLake`**. Crea o actualiza el modelo `SM_Iberian_Logistics` y el informe `RPT_Iberian_Logistics_Dashboard`, e imprime su URL.
5. *(Opcional, sin Fabric)* abre `powerbi/Iberian_Logistics.pbip` con Power BI Desktop. `python powerbi/local_data/build_local_data.py` regenera sus datos.

El pipeline es **idempotente**: borra y recrea todas las tablas y usa una semilla fija (42). Cada ejecución da exactamente las mismas cifras.

---

## 13. Conclusiones

- **Medallion como contrato de calidad:**
  - Bronze conserva el 100 % de lo recibido, incluso las líneas corruptas.
  - Silver aplica reglas explícitas y medibles: se descarta el 27 % de los clientes y el 41 % de los pedidos.
  - Gold expone solo métricas de negocio confiables.
  - El embudo y la auditoría hacen visible y trazable cada descarte.
- **Polyglot con sentido:**
  - PySpark aporta agilidad en ingesta y agregación.
  - Scala `Dataset[T]` aporta seguridad de tipos en la capa donde viven las reglas de negocio: los errores de esquema aparecen al compilar, no en producción.
- **Fabric simplifica la parte de BI:**
  - Direct Lake lee directamente los Delta de OneLake, sin importar datos ni gestionar credenciales.
  - Todo el despliegue (modelo + informe) es código versionable (TMDL/PBIR).
- **Hallazgos de negocio:**
  - RápidoSur necesita un plan de mejora de SLA (47 % a tiempo).
  - El 39 % de la cartera está en riesgo de abandono y concentra el 30 % del LTV.
  - Bilbao·Moda y Barcelona·Deportes son las combinaciones más rentables.
