# Proyecto Final Big Data · Arquitectura Medallion Polyglot en Microsoft Fabric

**Alumno:** Emmanuel Grande Sierra

**Caso práctico:** *Iberian Cloud Logistics & E-Commerce S.L.*, plantilla `Caso_Practico_Medallion_Polyglot_v3`. Se ha hecho en **Microsoft Fabric** (cuenta Trial) en lugar de Azure Databricks, **con autorización del profesor**, por los problemas que daban los clústeres locales (Docker) y Databricks. Todas las diferencias con la plantilla están justificadas en la sección [3. Desviaciones respecto al enunciado y justificación](#3-desviaciones-respecto-al-enunciado-y-justificación).

**Stack:** Fabric Runtime 1.3 (Spark 3.5 · Scala 2.12 · Delta Lake 3.2) · Lakehouse en OneLake · PySpark · Scala `Dataset[T]` · Spark SQL · Power BI (Direct Lake en Fabric y `.pbix` en modo Import).

| Capa | Lenguaje | Resultado |
|---|---|---|
| Landing (Files) | Python | 2 ficheros JSON Lines **sucios a propósito** (178 líneas de clientes, 890 de pedidos) |
| Bronze | PySpark | `bronze_customers`, `bronze_orders_shipments` + auditoría `audit_bronze_quality` |
| Silver | **Scala `Dataset[T]`** | `silver_customers` (130), `silver_orders_shipments` (521), `silver_pipeline_stats` |
| Gold | PySpark | `gold_dm_sales_performance`, `gold_dm_logistics_sla`, `gold_dm_customer_360_rfm` + `gold_dq_layer_funnel` |
| Consumo | Spark SQL + Power BI | 4 preguntas de negocio, `OPTIMIZE ZORDER BY` y dashboard de 4 páginas |

---

## Índice

- [Informe Ejecutivo](#informe-ejecutivo)
- [1. Entregables y estructura del repositorio](#1-entregables-y-estructura-del-repositorio)
- [2. Cumplimiento del enunciado](#2-cumplimiento-del-enunciado)
- [3. Desviaciones respecto al enunciado y justificación](#3-desviaciones-respecto-al-enunciado-y-justificación)
- [4. Adaptación Azure Databricks → Microsoft Fabric](#4-adaptación-azure-databricks--microsoft-fabric)
- [5. Arquitectura](#5-arquitectura)
- [6. Entorno: clúster de 3 nodos (1 Driver + 2 Executors) (Evidencia 1)](#6-entorno-clúster-de-3-nodos-1-driver--2-executors-evidencia-1)
- [7. Datos sucios a propósito (Landing)](#7-datos-sucios-a-propósito-landing)
- [8. Capa Bronze y auditoría de calidad](#8-capa-bronze-y-auditoría-de-calidad)
- [9. Capa Silver en Scala `Dataset[T]`](#9-capa-silver-en-scala-datasett)
- [10. Capa Gold: 3 datamarts](#10-capa-gold-3-datamarts)
- [11. Preguntas de negocio (Spark SQL) y optimización Delta](#11-preguntas-de-negocio-spark-sql-y-optimización-delta)
- [12. Dashboard Power BI](#12-dashboard-power-bi)
- [13. Problemas encontrados y soluciones](#13-problemas-encontrados-y-soluciones)
- [14. Cómo reproducirlo](#14-cómo-reproducirlo)
- [15. Conclusiones](#15-conclusiones)

---

## Informe Ejecutivo

*Dirigido a: comité de dirección de Iberian Cloud Logistics & E-Commerce S.L. Periodo analizado: pedidos de enero a octubre de 2026 (octubre, hasta el día 8).*

### Objetivo

Cada día llegan ficheros de clientes y pedidos con muchos errores: registros repetidos, datos vacíos, edades y precios imposibles, correos mal escritos y pedidos de clientes que no existen. El proyecto los convierte en información fiable, responde a las cuatro preguntas del comité y deja un cuadro de mando listo para consultar.

### Cifras clave

| Indicador | Valor |
|---|---:|
| Facturación (pedidos no cancelados) | **486.699,89 €** |
| Pedidos facturados | **383** |
| Ticket medio por pedido | **1.270,76 €** |
| Envíos gestionados (todos los estados) | **521** |
| Entregas a tiempo, sobre los 165 envíos entregados | **58,2 %** |
| Clientes en cartera | **130** |

*Fuente de cada cifra del informe: preguntas 1 a 4 (celdas 18–21 del notebook 01) y celda 22, "Cifras de apoyo al Informe Ejecutivo" ([§11.5](#115-cifras-de-apoyo-al-informe-ejecutivo)).*

### Respuestas a las cuatro preguntas

1. **¿Qué ciudades y categorías facturan más?**
   - Las cinco combinaciones que más facturan son:
     - Bilbao · Moda: 30.258 €, ticket medio de 1.441 €;
     - Barcelona · Deportes: 28.071 €, ticket medio de 1.651 €;
     - Sevilla · Electrónica: 25.950 €;
     - Sevilla · Deportes: 23.728 €;
     - Barcelona · Alimentación: 23.195 €.
   - Barcelona, Madrid, Bilbao y Sevilla generan el **70 %** de la facturación (entre el 17 % y el 18 % cada una). Málaga y Valencia solo el 14 % entre las dos.
2. **¿Qué operador logístico cumple peor los plazos?**
   - **RápidoSur** entrega a tiempo solo el **47,1 %** de sus envíos entregados, con **1,24 días** de retraso medio.
   - Además, es el operador con más envíos entregados (51).
   - EcoLogix es el que mejor cumple (73,5 %).
3. **¿Cómo está la cartera de clientes?**
   - **51 clientes (39 %) están en riesgo de abandono.** Suman 145.520 € de compras, el 30 % del valor de la cartera.
   - Los **12 mejores clientes** (*Champions*, el 9 %) aportan el 20 % del valor.
4. **¿Cuánta información llega inservible?**
   - Se descarta el **27 % de los registros de clientes** y el **41 % de los de pedidos**, por errores, duplicados o pedidos de clientes que no existen.
   - Ningún dato se pierde: lo recibido se guarda tal cual, y cada descarte queda contado y explicado (página 4 del cuadro de mando).

### Recomendaciones

1. **Plan de mejora con RápidoSur:**
   - fijarle un objetivo de entregas a tiempo (por ejemplo, ≥ 65 %), con penalizaciones;
   - mientras no lo cumpla, pasar volumen a EcoLogix, que cumple mucho mejor (73,5 % frente a 47,1 %) con un coste medio por envío parecido (14,39 € frente a 13,91 €).
2. **Campaña de reactivación** para los 51 clientes en riesgo, empezando por los de mayor gasto histórico. En paralelo, un **programa de fidelización** para los 39 clientes *Champion* y *Loyal High-Value*, que suman el 47 % del valor.
3. **Revisar cancelaciones y devoluciones.** 138 de los 521 envíos (26,5 %) se cancelan y 66 (12,7 %) se devuelven. Conviene conocer el motivo antes de invertir en captación.
4. **Corregir los datos en origen:**
   - el 61,6 % de las líneas de pedido (548 de 890) llega con la categoría, el operador o el estado escritos de forma no estándar;
   - acordar con los sistemas de origen formatos fijos (fechas, listas cerradas de valores, validación del correo) reduciría los descartes.

### Calidad del dato

- **Pedidos:** de 890 líneas recibidas, **521 son utilizables (58,5 %)**. El resto se descarta por:
  - cantidades o precios imposibles;
  - costes o plazos vacíos;
  - fechas imposibles;
  - duplicados;
  - pedidos de clientes inexistentes o descartados.
- **Clientes:** de 178 líneas, quedan **130 (73 %)**.

El proceso es repetible y da siempre las mismas cifras con los mismos datos.

### Siguientes pasos

1. **Automatizar la carga diaria**, con una alerta si el porcentaje de descartes supera un umbral.
2. **Guardar el histórico:** añadir cada día lo nuevo en lugar de reemplazarlo todo, para analizar tendencias.
3. **Pasar a una capacidad de pago** antes de que caduque la de prueba. Después, publicar el cuadro de mando como aplicación para dirección.
4. **Añadir márgenes y costes** para medir la rentabilidad por cliente y por operador, no solo la facturación.

---

## 1. Entregables y estructura del repositorio

```
├── README.md                                   ← esta documentación (incluye el Informe Ejecutivo)
├── README.pdf                                  ← la misma documentación exportada a PDF
├── notebooks/
│   ├── 01_Medallion_Polyglot_Fabric.ipynb      ← pipeline completo, ejecutado en Fabric (con salidas)
│   └── 02_Deploy_PowerBI_DirectLake.ipynb      ← despliegue del modelo y del informe, ejecutado en Fabric
├── powerbi/
│   ├── Iberian_Logistics.pbix                  ← dashboard de 4 páginas con los datos Gold exportados de Fabric
│   └── export_fabric/                          ← los 5 CSV exportados de Fabric que lleva el .pbix (con su SHA-256 en el notebook 02)
└── images/                                     ← evidencias (capturas 01–22, más 03a, 03b, 12b, 13b y 14b)
```

**Notebooks ejecutados.** Los dos notebooks se descargaron de Fabric después de ejecutarlos con *Ejecutar todo* en una sola sesión. Todas las celdas de código tienen salida y ninguna tiene error.

Las tablas interactivas de Fabric (`display()` y celdas `%%sql`) solo se dibujan dentro de Fabric. En Jupyter o VS Code aparecen como `SynapseWidget(...)` o `<Spark SQL result set ...>`. Por eso:
- casi todas las celdas imprimen su resultado en texto (reparto por executors, auditoría, Silver, vista previa de Gold, cifras de apoyo, `OPTIMIZE`, historial Delta y validación DAX);
- las capturas 03–14 muestran las salidas tal como se ven en Fabric.

Elementos creados en el área de trabajo de Fabric `WS_Iberian_Logistics_Medallion`:

![Área de trabajo de Fabric](images/01_workspace.png)

| Elemento | Tipo |
|---|---|
| `lh_iberian_logistics` | Lakehouse (con esquemas, `dbo`) + SQL analytics endpoint automático |
| `NB_Medallion_Polyglot_Fabric` | Notebook del pipeline (fichero `notebooks/01_...`) |
| `02_Deploy_PowerBI_DirectLake` | Notebook de despliegue de Power BI (fichero `notebooks/02_...`) |
| `SM_Iberian_Logistics` | Modelo semántico Direct Lake |
| `RPT_Iberian_Logistics_Dashboard` | Informe Power BI de 4 páginas |

---

## 2. Cumplimiento del enunciado

Las celdas se refieren al notebook `01_Medallion_Polyglot_Fabric.ipynb`, numeradas desde 0.

| # | Requisito del enunciado | Estado | Evidencia |
|---|---|---|---|
| R1 | Nombre completo del alumno en la cabecera | ✅ | Celda 0 del notebook 01 y cabecera de este documento |
| R2 | Clúster de 1 Driver + 2 Workers y **Evidencia 1**: Spark UI con el Driver y los 2 Executors, explicando `sc.defaultParallelism` | ✅ adaptado a Fabric: pool de **3 nodos**, Driver y Executors en máquinas distintas | Pool `Pool_3_Nodos_Small`, celdas 2 (`%%configure`) y 5 (`PASO 0.2`), [§6](#6-entorno-clúster-de-3-nodos-1-driver--2-executors-evidencia-1), `images/03a_...`, `03_...` y `03b_spark_ui_executors.png`. `defaultParallelism` = **8** |
| R3 | Generar las 2 fuentes JSON sucias | ✅ con suciedad extra pedida por el profesor | Celda 7, [§7](#7-datos-sucios-a-propósito-landing), `images/04_...` |
| R4 | Ej. 1, Bronze: leer los JSON, `_ingestion_timestamp`, `_source_file`, `repartition(4)`, Delta en `overwrite` y tablas `bronze_*` | ✅ | Celda 9, [§8](#8-capa-bronze-y-auditoría-de-calidad), `images/05_...` |
| R5 | Ej. 2, auditoría: nulos, edades fuera de `[18, 100]`, cantidades y precios `<= 0` y duplicados, con tabla comparativa en el informe | ✅ ampliado | Celda 11, tabla de [§8](#8-capa-bronze-y-auditoría-de-calidad), `images/06_...` y tabla `audit_bronze_quality` (25 controles con ID único y la acción que aplica Silver) |
| R6 | Ej. 3.1: `object SilverRules extends Serializable` con `isValidCustomer`, `toCustomerSilver`, `isValidOrder` y `toOrderSilver` (imputación de `actual_delivery_days`; `gross_amount`, `total_order_value`, `delay_days`, `is_on_time`) | ✅ | Celda 13, [§9](#9-capa-silver-en-scala-datasett) |
| R7 | Ej. 3.2: `.filter`, `.dropDuplicates`, `.map` y `.joinWith`, y guardar `silver_customers` y `silver_orders_shipments` | ✅ en el orden de la plantilla, más una regla de supervivencia para los casi duplicados | Celda 14, [§9](#9-capa-silver-en-scala-datasett), `images/07_...` |
| R8 | Ej. 4: los 3 datamarts Gold con el grano y las métricas pedidas, incluido `rfm_tier` | ✅ | Celda 16, [§10](#10-capa-gold-3-datamarts), `images/08_...` |
| R9 | Ej. 5: las 4 preguntas de negocio en Spark SQL | ✅ | Celdas 18–21, [§11](#11-preguntas-de-negocio-spark-sql-y-optimización-delta), `images/09_...` a `images/12_...`; cifras de apoyo en la celda 22 |
| R10 | Ej. 5.5: `OPTIMIZE ... ZORDER BY` sobre las 3 tablas Gold | ✅ con el nº de ficheros antes y después | Celda 23 (y `DESCRIBE HISTORY` en la 24), [§11.6](#116-optimización-delta-optimize--zorder-by), `images/13_...` |
| R11 | Conectar Power BI a las 3 tablas Gold | ✅ adaptado a Fabric | Notebook 02, [§12.1](#121-despliegue-en-fabric-direct-lake), `images/14_...` y `images/14b_...` |
| R12 | Dashboard de 3 páginas: Comercial/Ventas, Operaciones/SLA y Fidelización/RFM | ✅ (+1 página de calidad del dato) | [§12](#12-dashboard-power-bi): `images/15_...` a `18_...` (Fabric) y `19_...` a `22_...` (`.pbix`) |
| R13 | Entregar el notebook ejecutado y el `.pbix` | ✅ | `notebooks/` (ejecutados, 0 errores) y `powerbi/Iberian_Logistics.pbix` |
| R14 | Informe Ejecutivo | ✅ | Sección [Informe Ejecutivo](#informe-ejecutivo) de este documento y de `README.pdf` |

---

## 3. Desviaciones respecto al enunciado y justificación

La plantilla está escrita para Azure Databricks. Esta tabla recoge **todo** lo que se ha hecho de otra forma y por qué. Cada fila lleva su tipo:
- **Plataforma:** consecuencia directa del cambio a Fabric.
- **Limitación:** algo que Fabric no permite hacer igual.
- **Mejora:** decisión propia para obtener un resultado mejor.
- **Profesor:** indicación expresa del profesor.

En el notebook, cada celda afectada lleva además una nota `> **Desviación:**` que remite a esta sección.

| # | Qué pide la plantilla | Qué se hizo | Por qué | Impacto en el resultado | Evidencia |
|---|---|---|---|---|---|
| D1 | Azure Databricks (Trial de 14 días) | Microsoft Fabric (Trial) | **Profesor / Plataforma.** Lo autorizó el profesor por los problemas con los clústeres locales (Docker) y con Databricks | Mismo motor (Spark 3.5 y Delta Lake) y mismos lenguajes. Cambian los nombres de los servicios ([§4](#4-adaptación-azure-databricks--microsoft-fabric)) | `images/01_...` y celda 0 |
| D2 | Clúster multi-node de 3 VMs (1 Driver + 2 Workers) | Pool personalizado **`Pool_3_Nodos_Small`**: 3 nodos *Small* (4 vCores y 32 GB), tamaño fijo y sin asignación dinámica, fijado como pool del área de trabajo. Además, `%%configure`: 1 Driver y 2 Executors de 4 cores | **Plataforma.** En Fabric las máquinas no se crean a mano: se define un pool, y cada nodo aloja un solo proceso Spark (1 nodo = 1 executor). Con 3 nodos sale la topología de la plantilla. La primera versión usaba el *Starter Pool*, que colocaba las 3 JVM en un mismo nodo; se cambió a este pool para tener un clúster multinodo real | Ninguno: misma topología (Driver y 2 Executors en 3 máquinas distintas) y mismo paralelismo (8 cores). El pool tarda unos 3 minutos en arrancar, frente a los segundos del *Starter Pool* | Celdas 1, 2 y 5, `images/03a_...`, `03_...` y `03b_...` |
| D3 | Evidencia 1 en la Spark UI de Databricks (*Compute → Spark UI → Executors*) | *Supervisión → aplicación Spark → Servidor de historial de Spark → Executors* | **Plataforma.** Es la misma Spark UI, con otra ruta de acceso | Ninguno | `images/03b_spark_ui_executors.png` |
| D4 | `hive_metastore`, DBFS (`dbfs:/tmp/...`), base de datos `iberian_logistics_db` y `.option("path", ...)` | Lakehouse `lh_iberian_logistics`: los JSON en `Files/iberian_logistics_polyglot/landing_json` y tablas Delta **gestionadas** en `Tables/dbo` | **Plataforma.** Fabric no tiene DBFS ni `hive_metastore`. Las tablas gestionadas son las que leen el SQL endpoint y Direct Lake | Mismos nombres de tabla, sin el prefijo `iberian_logistics_db.`. El `PASO 0.1` borra y recrea las tablas en lugar de `DROP DATABASE`, así que sigue siendo idempotente | Celdas 4 y 9, `images/02_...` |
| D5 | `%python` / `%scala` / `%sql` y `dbutils.fs` | `%%pyspark` (por defecto) / `%%spark` / `%%sql` y `notebookutils.fs` | **Plataforma.** Es la sintaxis de los notebooks de Fabric | Ninguno | Todo el notebook 01 |
| D6 | Celda de datos *"Ejecutar sin modificar"*: 167 clientes y 853 pedidos | Mismo generador y misma semilla (42), con suciedad extra: **178 líneas de clientes y 890 de pedidos**. Además, `dbutils.fs.put` → escritura en OneLake | **Profesor.** El profesor pidió más datos sucios para trabajar a fondo la limpieza | Las cifras no coinciden con las de la plantilla. Toda la suciedad original se mantiene y se suman líneas JSON corruptas, fechas en varios formatos, catálogos mal escritos, *outliers*, costes y plazos nulos y casi duplicados | Celdas 6 y 7, [§7](#7-datos-sucios-a-propósito-landing), `images/04_...` |
| D7 | `spark.read.json(...)` | Lectura en modo `PERMISSIVE` con `_corrupt_record` | **Mejora** (necesaria por D6). Las líneas JSON corruptas ni rompen la ingesta ni se pierden | Bronze conserva el 100 % de lo recibido (178 y 890) | Celda 9, `images/05_...` |
| D8 | Contar nulos, rangos, valores `<= 0` y duplicados, e imprimirlos | Esos controles y los de la suciedad extra: 25 controles con identificador único (`C01`–`C10` clientes, `P01`–`P15` pedidos) y la **acción** que aplica Silver (*Descartado* o *Corregido*), guardados en la tabla `audit_bronze_quality` | **Mejora.** Cubre la suciedad extra, separa lo que se pierde de lo que solo se normaliza y permite enseñar la auditoría en el dashboard | Más trazabilidad. No cambia ninguna cifra de Silver ni de Gold | Celda 11, [§8](#8-capa-bronze-y-auditoría-de-calidad), `images/06_...` y página 4 |
| D9 | Filtros: IDs nulos, edad en `[18, 100]`, `quantity > 0`, `unit_price > 0` | Además:<br>• `unit_price <= 5.000` (*outlier*);<br>• coste de envío no nulo y `>= 0`;<br>• plazo prometido no nulo y `> 0`;<br>• fechas en 4 formatos admitidos;<br>• catálogos canónicos de ciudad, categoría, operador y estado (un estado de entrega fuera del catálogo `DELIVERED`/`IN_TRANSIT`/`CANCELLED`/`RETURNED` descarta el pedido) | **Mejora** (necesaria por D6). Sin estas reglas la suciedad extra llegaría a Gold. Por ejemplo, un pedido de 45.999 € inflaría la facturación | Se descartan más pedidos (41 %), pero todo lo que llega a Gold es coherente | Celda 13, [§9](#9-capa-silver-en-scala-datasett) |
| D10 | *"Validar que `email` contenga `@`"* | El cliente se conserva y el email inválido se guarda como `null` (también se exige que la `@` no vaya al principio y que haya un punto) | **Mejora / interpretación.** Descartar a un cliente por un email mal escrito eliminaría también sus pedidos válidos y su facturación | Los emails inválidos (17 en Bronze) se guardan como `null`. Ningún cliente se descarta por su email | Celda 13 |
| D11 | `filter` → `dropDuplicates("customer_id")` → `map` | Mismo orden, en dos pasos: `dropDuplicates` quita los duplicados exactos, y `groupByKey` (clave normalizada) + `reduceGroups` resuelve los casi duplicados con una **regla de supervivencia**: gana el registro más completo; a igualdad, el que llegó con la clave ya canónica; después, el de ingesta más reciente; y como último desempate, el contenido del registro | **Mejora.** `dropDuplicates("customer_id")` sobre la clave sin normalizar no ve que `CUST-0025` y `cust-0025 ` son el mismo cliente, y además se queda con un registro cualquiera. La regla hace la elección explícita y determinista | Se quitan 10 + 4 clientes y 10 + 20 pedidos (exactos + casi duplicados); en el ejemplo de `CUST-0025` sobrevive la versión con la clave canónica | Celdas 13 y 14, [§9](#9-capa-silver-en-scala-datasett), `images/07_...` |
| D12 | Lambdas de Scala y `case class` sin más | Funciones con nombre (`FilterFunction` / `MapFunction` / `ReduceFunction`), `Encoders.product[T]`, `OuterScopes.addOuterScope`, `@transient lazy val` y Runtime 1.3 | **Limitación.** En el REPL de Scala de Fabric las lambdas y las `case class` fallaban en los executors (`ClassCastException`, `NoClassDefFoundError`, encoders de clases internas). En Runtime 2.0 ni siquiera se inicializaban | El resultado es el mismo `Dataset[T]` tipado, con un código algo más largo | Celdas 13 y 14, [§13](#13-problemas-encontrados-y-soluciones) |
| D13 | Métricas del datamart de SLA (`sla_on_time_pct` = % de envíos con `is_on_time`) | Las pedidas + `delivered_shipments` y `on_time_shipments`. El plazo **solo se mide sobre los envíos entregados (`DELIVERED`)**: para `CANCELLED`, `IN_TRANSIT` y `RETURNED` las métricas de plazo quedan a `null` | **Mejora.** Un envío cancelado o en tránsito no tiene entrega, y en uno devuelto el circuito de devolución distorsiona el plazo: contarlos como "a tiempo" falsea el SLA. Con las dos columnas, Power BI calcula un % SLA ponderado sobre entregados en lugar de promediar porcentajes | % SLA global = 58,2 % (96 de 165 entregas a tiempo). La pregunta 2, la medida `% SLA (entregados)` y el dashboard dan la misma cifra (RápidoSur 47,1 %) | Celdas 16 y 19, medida `% SLA (entregados)` |
| D14 | RFM: agrupar por cliente a partir de los pedidos no cancelados | Se parte de `silver_customers` con *left join* a los pedidos no cancelados. Los clientes sin compras se clasifican como *At Risk / Churn* | **Mejora.** Así aparece la cartera completa: un cliente que no compra es justo el riesgo que se quiere detectar | 130 clientes en el RFM en lugar de 123. Los 7 sin compras están en *At Risk / Churn* | Celda 16, [§10](#10-capa-gold-3-datamarts) |
| D15 | `recency_days` (la plantilla no fija la fecha de referencia) | Fecha de corte del dataset: último pedido + 1 día = **2026-10-09** | **Mejora.** El resultado es reproducible. Con `current_date()` la recencia crecería cada día y, con el tiempo, todos los clientes acabarían en *At Risk* | La segmentación no depende del día en que se ejecute | Celda 16 |
| D16 | Solo las tablas pedidas | Tablas extra: `audit_bronze_quality`, `silver_pipeline_stats` y `gold_dq_layer_funnel` | **Mejora.** Miden el paso de Bronze a Silver (pregunta 4) y alimentan la página de calidad | Ninguno sobre las tablas pedidas | [§8](#8-capa-bronze-y-auditoría-de-calidad)–[§10](#10-capa-gold-3-datamarts), `images/18_...` |
| D17 | Power BI Desktop con el conector de Databricks (*token* personal) e importación de las 3 tablas Gold | Modelo semántico **Direct Lake** `SM_Iberian_Logistics` (5 tablas, 18 medidas DAX) e informe `RPT_Iberian_Logistics_Dashboard`, desplegados por la API REST de Fabric desde el notebook 02 | **Plataforma / Mejora.** En Fabric el modelo lee los Delta de OneLake sin copiar datos ni guardar *tokens*, y todo el despliegue queda como código (TMDL y PBIR) | Las cifras son idénticas a las de Spark SQL (validación DAX) | Notebook 02, `images/14_...` y `images/14b_...` |
| D18 | Entregar el `.pbix` conectado a Databricks | `.pbix` en **modo Import** con la **exportación real de las 5 tablas del modelo desde Fabric** (última celda del notebook 02: CSV en `Files/export_pbix`, con su huella SHA-256) y el mismo diseño de informe que en Fabric | **Limitación.** Un informe Direct Lake no se puede abrir como `.pbix` local sin el área de trabajo de Fabric, y la cuenta Trial caduca. Así el `.pbix` se abre en cualquier Power BI Desktop, sin conexión ni credenciales | Mismos datos fila a fila que las tablas Gold de Fabric (son los mismos ficheros) y mismas cifras, pero no se actualizan solos: hay que volver a exportar | `powerbi/Iberian_Logistics.pbix`, [§12.3](#123-el-entregable-pbix), `images/19_...` a `22_...` |
| D19 | Dashboard de 3 páginas con 3 tablas | 4 páginas (más *Calidad del Dato*) y 5 tablas en el modelo (más la auditoría y el embudo) | **Mejora.** Enseña la calidad del dato a negocio y responde visualmente a la pregunta 4 | Las 3 páginas pedidas están completas | `images/18_...` y `22_...` |
| D20 | (La plantilla no lo trata) | Las tablas Gold se escriben con **V-Order** (`spark.sql.parquet.vorder.default = true`) | **Mejora.** Las áreas de trabajo nuevas de Fabric usan el perfil `writeHeavy`, que deja V-Order desactivado. V-Order es el formato Parquet optimizado que lee Direct Lake, y Gold es la capa que consume Power BI | Ninguno sobre las cifras; mejor lectura desde Power BI | Celda 16 (imprime el perfil y la configuración) |
| D21 | Normalizar `segment` a `VIP`, `BASICO` o `ESTANDAR` (no dice qué hacer con los nulos, aunque su generador los incluye) | Un segmento nulo se guarda como `ESTANDAR` (19 filas de Bronze, control C08) | **Interpretación.** La plantilla fija un catálogo cerrado de 3 valores y `ESTANDAR` es el segmento por defecto de un cliente sin categoría comercial. Descartar al cliente perdería también sus pedidos válidos, y un cuarto valor (`DESCONOCIDO`) rompería el catálogo pedido | `ESTANDAR` incluye a los clientes sin segmento informado, así que su peso en el reparto por segmento (56,5 % de la facturación en la página 1) está algo inflado. Se indica en el dashboard (§12.2) | Celda 13 (`normSegment`), control C08 |

---

## 4. Adaptación Azure Databricks → Microsoft Fabric

| Enunciado (Databricks) | Implementación en Microsoft Fabric |
|---|---|
| Clúster multi-node: 1 Driver + 2 Workers | Pool personalizado `Pool_3_Nodos_Small` (3 nodos *Small* de 4 vCores, tamaño fijo) como pool del área de trabajo + `%%configure`: `numExecutors: 2`, 4 cores por executor y `dynamicAllocation` desactivado |
| `%python` / `%scala` / `%sql` | Magics de celda `%%pyspark` (por defecto), `%%spark` (Scala) y `%%sql` |
| DBFS `dbfs:/tmp/...` | Sección **Files** del Lakehouse en OneLake (`Files/iberian_logistics_polyglot/landing_json`) |
| `hive_metastore.iberian_logistics_db` | Lakehouse `lh_iberian_logistics`, esquema `dbo`, tablas Delta gestionadas |
| `dbutils.fs` | `notebookutils.fs` |
| *Compute → Spark UI → Executors* | *Supervisión → aplicación Spark → Servidor de historial de Spark → Executors*, y además `statusTracker().getExecutorInfos()` desde el notebook |
| Power BI Desktop + conector de Databricks (*token* personal) | Modelo semántico **Direct Lake** creado por API REST con la identidad del usuario, más un `.pbix` en modo Import para abrirlo sin Fabric |
| `OPTIMIZE ... ZORDER BY` | Igual (Delta Lake). Además, Gold se escribe con **V-Order**, que en las áreas de trabajo nuevas viene desactivado (perfil `writeHeavy`) |

---

## 5. Arquitectura

```
 Landing (Files, JSON Lines sucios)
        │  PySpark · PERMISSIVE + _corrupt_record · _ingestion_timestamp · _source_file
        ▼
 BRONZE  bronze_customers · bronze_orders_shipments      ──► audit_bronze_quality (25 controles + totales)
        │  Scala Dataset[T] · case classes · SilverRules
        │  (filter → dropDuplicates → groupByKey/reduceGroups → map → joinWith)
        ▼
 SILVER  silver_customers · silver_orders_shipments      ──► silver_pipeline_stats (embudo)
        │  PySpark · agregaciones, percentiles, RFM · escritura V-Order
        ▼
 GOLD    gold_dm_sales_performance · gold_dm_logistics_sla · gold_dm_customer_360_rfm · gold_dq_layer_funnel
        │  Spark SQL (4 preguntas) · OPTIMIZE ZORDER BY
        ▼
 SQL analytics endpoint ──► Modelo semántico Direct Lake (TMDL, 18 medidas DAX) ──► Informe PBIR (4 páginas)
        │
        └─► Files/export_pbix (CSV + SHA-256) ──► .pbix (modo Import, mismo informe)
```

Todas las tablas son Delta gestionadas en `Tables/dbo` del Lakehouse:

![Lakehouse tras la ejecución final: tablas Bronze, Silver y Gold, carpetas de landing y export_pbix, y vista previa de audit_bronze_quality (27 filas)](images/02_lakehouse_tablas.png)

---

## 6. Entorno: clúster de 3 nodos (1 Driver + 2 Executors) (Evidencia 1)

**El clúster.** La plantilla pide un clúster *multi-node* de 3 máquinas (1 Driver + 2 Workers). En Fabric no se crean máquinas a mano: se define un **pool de Spark**. En el área de trabajo se creó el pool personalizado `Pool_3_Nodos_Small`, que es su pool predeterminado:
- familia *Memory optimized*, tamaño *Small* (4 vCores y 32 GB por nodo);
- **3 nodos fijos**, sin escalado automático ni asignación dinámica de executors.

En Fabric cada nodo aloja un solo proceso Spark (1 nodo = 1 executor), así que con 3 nodos el Driver y los 2 Executors quedan en **3 máquinas distintas**, como en el clúster de la plantilla (desviación D2).

![Pool personalizado de 3 nodos, predeterminado del área de trabajo](images/03a_pool_3_nodos.png)

La celda `%%configure` fija además la sesión en **1 Driver + 2 Executors de 4 cores**, sin autoescalado. La celda `PASO 0.2` comprueba la sesión y muestra en qué máquina corre cada proceso y cada partición:

| Métrica | Valor |
|---|---|
| Versión de Spark | 3.5.5.5.4 (Fabric Runtime 1.3) |
| `sc.defaultParallelism` | **8** (2 executors × 4 cores) |
| Particiones de shuffle SQL | 200 |
| Procesos JVM | **3**, en 3 nodos distintos |
| Driver | nodo `vm-92499340` |
| Executor 1 | nodo `vm-b3801152` (IP 10.12.32.5): particiones 1, 3, 5 y 7 |
| Executor 2 | nodo `vm-87a94192` (IP 10.12.32.6): particiones 0, 2, 4 y 6 |
| Reparto de prueba | 10.000 registros en 8 particiones de 1.250: 5.000 por executor |

El mapa executor → nodo sale del `BlockManager` del Driver. Cada partición informa además de su *hostname*, su IP y su contenedor YARN.

![PASO 0.2: el Driver y los 2 Executors en 3 nodos distintos y el reparto de las 8 particiones](images/03_sesion_spark_driver_2_executors.png)

**Evidencia 1: Spark UI → Executors.** Captura de la Spark UI de la sesión que ejecutó el notebook 01 (*Supervisión → aplicación `NB_Medallion_Polyglot_Fabric_9705a64e...` → Servidor de historial de Spark → Executors*). Se ven:
- el **Driver** (`vm-92499340`) y los **2 Executors**: `1` en `vm-b3801152` y `2` en `vm-87a94192`, **tres direcciones distintas**, los tres en estado *Active*;
- **4 cores** en cada executor (8 en total) y 0 en el driver;
- las **3.489 tareas** de la sesión repartidas entre los dos executors: 2.273 en el 1 y 1.216 en el 2.

![Spark UI: Driver y 2 Executors en 3 nodos distintos, con 4 cores cada executor](images/03b_spark_ui_executors.png)

**¿Qué devolvió `sc.defaultParallelism`?** Devolvió **8**: la suma de los cores de todos los executors (2 × 4). El driver no ejecuta tareas, así que no cuenta.

Es el número de particiones que Spark usa por defecto al paralelizar una colección (`sc.parallelize`): una por core, para que todos trabajen a la vez. La prueba del `PASO 0.2` reparte 10.000 registros en 8 particiones de 1.250, y las 8 tareas corren a la vez en los 2 executors, 4 en cada nodo.

---

## 7. Datos sucios a propósito (Landing)

El generador es el de la plantilla (misma semilla, 42) y mantiene toda su suciedad original: 167 clientes y 853 pedidos. **Por indicación del profesor**, que pidió más datos sucios para trabajar a fondo la limpieza, se le ha añadido suciedad extra (desviación D6). El resultado son **178 líneas de clientes y 890 de pedidos**.

| Tipo de suciedad | Clientes | Pedidos |
|---|---|---|
| Duplicados exactos | uno de cada 12 clientes | uno de cada 15 pedidos |
| "Casi duplicados": misma clave con otro formato (`cust-0025 `, `ord-00022`) | uno de cada 25 clientes | uno de cada 22 pedidos |
| Claves nulas o vacías | 5 `null` + 3 `""` | uno de cada 30 pedidos, sin cliente |
| Valores fuera de rango | edades `-10`, `999` y `null` | cantidades `-3` y `0`, precio `-99.99`, *outlier* `45999`, coste de envío negativo o nulo |
| Emails inválidos | sin `@`, vacíos, en MAYÚSCULAS con espacios | – |
| Texto inconsistente | `" madrid"`, `MÁLAGA`, `Malaga`; segmentos `" vip "` y `basico` | `ELECTRONICA `, `hogar`, `expressiberia`, `Eco Logix`, `delivered `, `Cancelled` |
| Fechas en varios formatos o imposibles | `dd/MM/yyyy`, `yyyy/MM/dd` | `dd/MM/yyyy`, `2026/13/45` |
| Plazos nulos | – | `actual_delivery_days` nulo (se imputa) y `promised_delivery_days` nulo (se descarta) |
| Líneas JSON corruptas | 2 | 1 |
| Integridad referencial | – | pedidos de clientes inexistentes (`CUST-0151` a `CUST-0160`) |

La celda 7 imprime unas líneas reales de cada fichero. En la captura se ven, por ejemplo:
- un email en mayúsculas y con espacios (`  CLIENTE33@IberianLogistics.ES `);
- fechas `2025/03/12` y `06/01/2025`;
- `BILBAO`, `basico` y la clave ` cust-0038`;
- un duplicado exacto (`CUST-0036`) con email sin `@`;
- líneas JSON truncadas (`CUST-0999`, `ORD-99999`);
- en pedidos: un precio de `45999.0` sin cliente, `expressiberia`, `Cancelled`, `Delivered` y ` in_transit`.

![Landing: muestra de las líneas JSON sucias tal como llegan](images/04_landing_json_sucio.png)

---

## 8. Capa Bronze y auditoría de calidad

**Bronze (PySpark):**
- Lectura en modo `PERMISSIVE`: las líneas corruptas se conservan en `_corrupt_record`, así que en Bronze **no se pierde ningún registro**.
- Columnas de auditoría `_ingestion_timestamp` y `_source_file` (`_metadata.file_path`).
- `repartition(4)` antes de escribir en Delta (`overwrite`).

![Ingesta Bronze](images/05_bronze_ingesta.png)

**Auditoría (`audit_bronze_quality`).** Se cuentan las filas sucias de cada tabla Bronze y el resultado se guarda como tabla para el dashboard. Esta es la **tabla comparativa** que pide el enunciado.

Cada control tiene un **identificador único** (`C` = clientes, `P` = pedidos) y la **acción** que le aplica Silver:
- **Descartado:** la fila no llega a Silver.
- **Corregido:** la fila sigue, pero Silver la normaliza o imputa.

Los controles se solapan (una fila puede tener varias incidencias), así que no se suman para obtener filas. Por eso el resumen final de la celda 11 (por ejemplo, *Pedidos · Descartado 483*) cuenta **incidencias**, no filas. Las filas que no llegan a Silver son 48 clientes y 369 pedidos (pregunta 4). El segmento se compara **después de normalizarlo** (sin tildes ni espacios y en mayúsculas): `Estándar` o `Básico` no cuentan como suciedad; solo los nulos.

| ID | Clientes (178 filas en Bronze) | Acción | Filas |
|---|---|---|---:|
| C01 | Registros JSON corruptos | Descartado | 2 |
| C02 | `customer_id` nulo o vacío | Descartado | 8 |
| C03 | Edad nula o fuera de [18, 100] | Descartado | 24 |
| C04 | Duplicados exactos | Descartado | 18 |
| C05 | Duplicados de clave normalizada | Descartado | 18 |
| C06 | Clave con espacios o minúsculas | Corregido | 13 |
| C07 | Email inválido (se guarda `null`) | Corregido | 17 |
| C08 | Segmento nulo o fuera de catálogo (se asigna `ESTANDAR`) | Corregido | 19 |
| C09 | Ciudad con formato no canónico | Corregido | 24 |
| C10 | Fecha de alta en formato no ISO | Corregido | 19 |

| ID | Pedidos (890 filas en Bronze) | Acción | Filas |
|---|---|---|---:|
| P01 | Registros JSON corruptos | Descartado | 1 |
| P02 | `customer_id` nulo o vacío | Descartado | 54 |
| P03 | Cantidad ≤ 0 | Descartado | 75 |
| P04 | Precio ≤ 0 o > 5.000 € | Descartado | 43 |
| P05 | Coste de envío nulo o negativo | Descartado | 60 |
| P06 | Plazo prometido nulo | Descartado | 40 |
| P07 | Fecha imposible o ilegible | Descartado | 22 |
| P08 | Duplicados exactos | Descartado | 53 |
| P09 | Duplicados de clave normalizada | Descartado | 89 |
| P10 | Cliente inexistente (huérfano) | Descartado | 46 |
| P11 | Clave con espacios o minúsculas | Corregido | 70 |
| P12 | Días reales nulos (se imputa el plazo prometido) | Corregido | 27 |
| P13 | Fecha de pedido en formato no ISO | Corregido | 111 |
| P14 | Categoría u operador no canónico | Corregido | 233 |
| P15 | Estado de entrega no canónico | Corregido | 432 |

![Auditoría de calidad en Bronze](images/06_auditoria_calidad_bronze.png)

---

## 9. Capa Silver en Scala `Dataset[T]`

La limpieza se hace en **Scala con tipado fuerte**:

- **Contratos de datos:** `case class` `CustomerRaw`, `CustomerSilver`, `OrderRaw` y `OrderSilver`.
- **Reglas:** en `object SilverRules extends Serializable` (`isValidCustomer`, `toCustomerSilver`, `isValidOrder`, `toOrderSilver`, más la regla de supervivencia `bestCustomer` / `bestOrder`).
- **Funciones con nombre:** `FilterFunction`, `MapFunction` y `ReduceFunction` serializables que se envían a los executors (desviación D12).
- **Sello de lote:** `processed_at` se calcula **una vez en el Driver** y se pasa a las funciones de transformación. Todas las filas de una ejecución comparten el mismo sello (la celda lo comprueba: 1 valor distinto), en vez de leer el reloj fila a fila en cada executor.

**Reglas de clientes**
- Se descartan los `customer_id` nulos o vacíos y las edades nulas o fuera de `[18, 100]`.
- Clave normalizada (`trim` + mayúsculas).
- Nombre con espacios normalizados y en *Title Case*.
- Ciudad contrastada con un catálogo canónico con tildes.
- `segment` → `VIP` / `BASICO` / `ESTANDAR` (si es nulo, `ESTANDAR`).
- Email en minúsculas; si no es válido, `null` (desviación D10).
- Fecha parseada en modo estricto, con 4 formatos admitidos.

**Reglas de pedidos**
- Se descartan los pedidos con:
  - IDs nulos;
  - `quantity ≤ 0`;
  - `unit_price ≤ 0` o `> 5.000` (*outlier*);
  - coste de envío nulo o negativo;
  - plazo prometido nulo;
  - fechas que no se pueden parsear;
  - estado de entrega fuera del catálogo `DELIVERED` / `IN_TRANSIT` / `CANCELLED` / `RETURNED` (tras normalizarlo).
- Si `actual_delivery_days` es nulo, se imputa `promised_delivery_days`.
- Se calculan `gross_amount`, `total_order_value`, `delay_days` e `is_on_time`.
- Se normalizan la categoría, el operador y el estado.

**Flujo** (el orden de la plantilla, con la deduplicación en dos pasos):

`filter` → `dropDuplicates` (duplicados exactos) → `groupByKey(clave normalizada)` + `reduceGroups(regla de supervivencia)` (casi duplicados) → `map` → `joinWith` contra `silver_customers` (integridad referencial).

**Regla de supervivencia (D11).** Cuando una misma clave normalizada llega varias veces (`CUST-0025` y `cust-0025 `), sobrevive:
1. el registro **más completo** (más campos informados y válidos);
2. a igualdad, el que llegó con la **clave ya en formato canónico**;
3. después, el de **ingesta más reciente** (`_ingestion_timestamp`);
4. como último desempate, el contenido del registro.

Es un máximo sobre un orden total, así que el resultado es determinista y no depende del orden en que `reduceGroups` combine las particiones. Con `dropDuplicates("customer_id")`, en cambio, se conserva un registro cualquiera.

| Deduplicación | Clientes | Pedidos |
|---|---:|---:|
| Válidos tras el `filter` | 144 | 679 |
| Sin duplicados exactos (`dropDuplicates`) | 134 | 669 |
| Tras la regla de supervivencia (`reduceGroups`) | 130 | 649 |

En la salida de la celda 14 se ve el ejemplo de `CUST-0025`: entran `CUST-0025` (Sevilla) y `cust-0025 ` (SEVILLA), y sobrevive `CUST-0025`, la versión con la clave canónica.

| Etapa | Clientes | Pedidos |
|---|---:|---:|
| 1. Bronze (raw) | 178 | 890 |
| 2. Reglas de calidad | 144 | 679 |
| 3. Deduplicado | 130 | 649 |
| 4. Integridad referencial | **130** | **521** |

En la etapa 4 se pierden 128 pedidos: los de clientes inexistentes y los de clientes descartados en Silver.

![Silver en Scala: embudo, deduplicación en dos pasos, regla de supervivencia y sello de lote](images/07_silver_scala_datasets.png)

---

## 10. Capa Gold: 3 datamarts

| Datamart | Grano | Métricas | Filas |
|---|---|---|---:|
| `gold_dm_sales_performance` | `year_month` × `city` × `segment` × `product_category`, sin `CANCELLED` | `total_orders`, `total_units_sold`, `total_gross_revenue`, `total_billed_amount`, `avg_order_ticket` | 297 |
| `gold_dm_logistics_sla` | `carrier` × `city` × `delivery_status` | `total_shipments`, `delivered_shipments` y `on_time_shipments` (extra, D13), `avg_promised_days`, `avg_actual_days`, `avg_delay_days`, `sla_on_time_pct`, `avg_shipping_cost`. Las métricas de plazo solo se calculan sobre `DELIVERED` | 107 |
| `gold_dm_customer_360_rfm` | cliente (`customer_id`, `full_name`, `city`, `segment`, `age`), incluidos los clientes sin compras (D14) | `frequency_orders`, `monetary_ltv`, `avg_ticket`, `last_order_date`, `recency_days`, `customer_on_time_experience_pct` (sobre sus pedidos entregados), `rfm_tier` | 130 |
| `gold_dq_layer_funnel` *(extra)* | entidad × etapa | registros por etapa del pipeline | 8 |

**Segmentación RFM.**
- La recencia se mide contra la **fecha de corte del dataset**: el último pedido + 1 día, es decir, 2026-10-09 (D15). Así el resultado es reproducible.
- Los umbrales son el percentil 75 de los clientes con compras: frecuencia ≥ 4 pedidos y LTV ≥ 5.487,74 €.

| Segmento | Regla |
|---|---|
| **Champion** | recencia ≤ 45 días, y frecuencia y LTV ≥ P75 |
| **At Risk / Churn** | recencia ≥ 90 días, o sin compras |
| **Loyal High-Value** | LTV o frecuencia ≥ P75 |
| **Regular** | resto |

**SLA solo sobre envíos entregados (D13).** `is_on_time` se calcula en Silver como pide la plantilla (`delay_days <= 0`), pero en Gold el cumplimiento de plazo solo se mide en los envíos `DELIVERED`:
- en `CANCELLED` e `IN_TRANSIT` no hay entrega;
- en `RETURNED` el circuito de devolución distorsiona el plazo.

Para esos estados, `on_time_shipments`, `avg_actual_days`, `avg_delay_days` y `sla_on_time_pct` quedan a `null` (no aplica). El % SLA global es **58,2 %** (96 de 165 entregas a tiempo).

**V-Order (D20).** Antes de escribir Gold, la celda activa `spark.sql.parquet.vorder.default` (imprime `Perfil de recursos: writeHeavy | V-Order en Gold: true`), porque estas tablas las lee Power BI en modo Direct Lake.

La celda 16 imprime el número de filas de cada datamart, los umbrales RFM y una **vista previa de los 3 datamarts** en texto:
- las 5 filas de ventas con más facturación;
- las combinaciones operador × ciudad entregadas con peor % SLA;
- los 5 clientes con más LTV;
- el recuento por `rfm_tier`.

![Capa Gold: vista previa de los 3 datamarts](images/08_gold_datamarts.png)

---

## 11. Preguntas de negocio (Spark SQL) y optimización Delta

### Pregunta 1: las 5 combinaciones Ciudad + Categoría que más facturan

| Ciudad | Categoría | Facturación (€) | Pedidos | Ticket medio (€) |
|---|---|---:|---:|---:|
| Bilbao | Moda | 30.258,26 | 21 | 1.440,87 |
| Barcelona | Deportes | 28.070,93 | 17 | 1.651,23 |
| Sevilla | Electrónica | 25.949,53 | 17 | 1.526,44 |
| Sevilla | Deportes | 23.728,06 | 18 | 1.318,23 |
| Barcelona | Alimentación | 23.195,14 | 19 | 1.220,80 |

![Pregunta 1](images/09_q1_top_ciudad_categoria.png)

### Pregunta 2: operador con peor % SLA On-Time en envíos entregados

| Operador | Envíos entregados | % SLA On-Time | Retraso medio (días) |
|---|---:|---:|---:|
| **RápidoSur** | 51 | **47,06 %** | **1,24** |
| TransNorte | 47 | 57,45 % | 0,85 |
| ExpressIberia | 33 | 60,61 % | 0,85 |
| EcoLogix | 34 | 73,53 % | 0,29 |

**Respuesta:** **RápidoSur** es el operador que peor cumple. Entrega a tiempo menos de la mitad de sus envíos, con 1,24 días de retraso medio, y además es el que más envíos entregados mueve. EcoLogix es el mejor (73,5 %).

![Pregunta 2](images/10_q2_sla_operadores.png)

### Pregunta 3: clientes y LTV acumulado por segmento RFM

| Segmento RFM | Clientes | % clientes | LTV acumulado (€) | % LTV |
|---|---:|---:|---:|---:|
| At Risk / Churn | 51 | 39,23 % | 145.519,71 | 29,90 % |
| Loyal High-Value | 27 | 20,77 % | 131.081,41 | 26,93 % |
| Regular | 40 | 30,77 % | 113.998,64 | 23,42 % |
| Champion | 12 | 9,23 % | 96.100,13 | 19,75 % |

**Lectura:** el 39 % de la cartera está en riesgo de abandono y concentra casi el 30 % del valor histórico, lo que justifica una campaña de reactivación. Los 12 *Champions* (el 9 % de los clientes) aportan casi el 20 % del LTV.

![Pregunta 3](images/11_q3_rfm_tiers.png)

### Pregunta 4: % de registros de Bronze descartados al pasar a Silver

| Entidad | Filas Bronze | Filas Silver | Descartadas | % descartado |
|---|---:|---:|---:|---:|
| Clientes | 178 | 130 | 48 | **26,97 %** |
| Pedidos | 890 | 521 | 369 | **41,46 %** |

![Pregunta 4](images/12_q4_descartes_bronze_silver.png)

### 11.5 Cifras de apoyo al Informe Ejecutivo

La celda 22 calcula sobre Silver y Gold todas las cifras que usa el [Informe Ejecutivo](#informe-ejecutivo) y que no salen directamente de las 4 preguntas. Así cada número del informe tiene su origen en el notebook:

| Cifra del informe | Valor | Apartado de la celda 22 |
|---|---|---|
| Facturación, pedidos facturables y ticket medio | 486.699,89 € · 383 · 1.270,76 € | a) |
| Barcelona, Madrid, Bilbao y Sevilla: 70 % de la facturación; Málaga y Valencia: 14 % | 18,2 + 17,7 + 17,3 + 17,1 = 70,3 %; 8,3 + 5,7 = 14,0 % | a) |
| % SLA global sobre entregados | 58,2 % (96 de 165) | b) |
| Coste medio de envío de EcoLogix y de RápidoSur | 14,39 € y 13,91 € | b) |
| Cancelados y devueltos | 138 (26,5 %) y 66 (12,7 %) de 521 | c) |
| Clientes con y sin compras | 123 y 7 de 130 | d) |
| Pedidos con texto de catálogo mal escrito | 548 de 890 (61,6 %) | e) |

![Cifras de apoyo al Informe Ejecutivo](images/12b_cifras_informe_ejecutivo.png)

### 11.6 Optimización Delta (OPTIMIZE + ZORDER BY)

`OPTIMIZE ... ZORDER BY` sobre las 3 tablas Gold, por las columnas que más filtra el dashboard:
- `(year_month, city)` en ventas;
- `(carrier, city)` en SLA;
- `(rfm_tier, city)` en RFM.

La celda 23 mide el número de ficheros Parquet de cada tabla antes y después (`DESCRIBE DETAIL`), además de las métricas de la propia operación:

| Sentencia | Ficheros antes | Eliminados | Nuevos | Ficheros después |
|---|---:|---:|---:|---:|
| `OPTIMIZE bronze_customers` | 4 | 4 | 1 | **1** |
| `OPTIMIZE bronze_orders_shipments` | 4 | 4 | 1 | **1** |
| `OPTIMIZE gold_dm_sales_performance ZORDER BY (year_month, city)` | 1 | 1 | 1 | 1 |
| `OPTIMIZE gold_dm_logistics_sla ZORDER BY (carrier, city)` | 1 | 1 | 1 | 1 |
| `OPTIMIZE gold_dm_customer_360_rfm ZORDER BY (rfm_tier, city)` | 1 | 1 | 1 | 1 |

Cómo se leen estos resultados:
- **Bronze sí se compacta.** Se escribió con `repartition(4)`, así que cada tabla tenía 4 ficheros pequeños, uno por partición. `OPTIMIZE` los junta en 1.
- **Gold ya estaba en 1 fichero.** Las tablas son pequeñas (107–297 filas) y Fabric las escribió en un solo fichero. Aun así, `ZORDER BY` reescribe ese fichero ordenando las filas por las columnas indicadas (1 eliminado, 1 nuevo). Con este volumen la mejora no se nota. Con datos reales, la ordenación permite saltarse ficheros enteros al filtrar por esas columnas (*data skipping*).
- La celda imprime también el perfil de recursos (`writeHeavy`) y que V-Order está activo.

![OPTIMIZE: ficheros antes y después](images/13_optimize_zorder.png)

La celda 24 muestra el historial Delta (`DESCRIBE HISTORY`, *time travel*) de una tabla Bronze y otra Gold, con la versión del `OPTIMIZE` y sus ficheros eliminados y añadidos (4 → 1 en Bronze), y el inventario final de las 10 tablas:

![DESCRIBE HISTORY e inventario final del Lakehouse](images/13b_describe_history.png)

---

## 12. Dashboard Power BI

### 12.1 Despliegue en Fabric (Direct Lake)

En Fabric no hace falta Power BI Desktop ni un *token* personal. El notebook `02_Deploy_PowerBI_DirectLake` usa la **API REST de Fabric** (`sempy.fabric.FabricRestClient`, autenticado con la identidad del usuario) y hace 4 cosas:

1. **Sincroniza** los metadatos del SQL analytics endpoint (`refreshMetadata`) para que vea las tablas Gold recién recreadas.
2. Crea o actualiza el **modelo semántico Direct Lake** `SM_Iberian_Logistics` a partir de una definición **TMDL**:
   - 5 tablas y 18 medidas DAX;
   - los porcentajes y medias se calculan ponderados, no promediando porcentajes; por ejemplo, `% SLA (entregados) = DIVIDE([Entregas a Tiempo], [Envíos Entregados])` y el retraso medio ponderado por `delivered_shipments`;
   - después hace el *framing* (refresco).
3. **Valida** el modelo con una consulta DAX.
4. Crea o actualiza el **informe** `RPT_Iberian_Logistics_Dashboard` a partir de una definición **PBIR** (4 páginas).

La celda imprime los 3 últimos refrescos del modelo. Los dos de esta ejecución (12:10) están *Completed*. El tercero (11:53, *Failed*, `DirectLake_TableNotFound`) es un *framing* automático que Fabric lanzó mientras el notebook 01 borraba y recreaba las tablas Gold. Es justo el caso que resuelve el paso 0 de la celda: sincronizar el SQL endpoint (`refreshMetadata`) antes de refrescar el modelo.

![Despliegue del modelo y validación DAX](images/14_powerbi_deploy_modelo_dax.png)

La validación DAX cuadra con Spark SQL:
- facturación total: **486.699,89 €**;
- pedidos no cancelados: **383**;
- % SLA sobre envíos entregados: **58,2 %**;
- clientes: **130**.

![Despliegue del informe PBIR y exportación de las 5 tablas para el .pbix, con su SHA-256](images/14b_powerbi_deploy_informe.png)

### 12.2 Diseño del informe (4 páginas)

Son las 3 páginas que pide el enunciado más una de calidad del dato. Criterios comunes:
- **KPIs** arriba, con el valor completo (sin abreviar en "mil").
- **Etiquetas de datos** en las barras, columnas y en la línea mensual, para leer el valor sin pasar el ratón. El gráfico combinado por categoría no las lleva, para no tapar la línea del ticket medio.
- Ejes de valor principales que **empiezan en 0**, para no exagerar las diferencias. La excepción es el eje secundario del ticket medio en el gráfico combinado, que se ajusta a su rango (1.200–1.400 €) para que se vea la variación entre categorías.
- Ejes, leyendas y columnas **en español** (Ciudad, Mes, Categoría, Operador, Segmento RFM…).
- Importes en **€**.
- **Segmentadores** en cada página, y los gráficos se filtran entre sí al hacer clic.

**1. Comercial · Ventas:**
- KPIs: facturación, pedidos, unidades y ticket medio.
- Evolución mensual de la facturación, con el eje desde 0. Octubre es un mes parcial (datos hasta el día 8) y el título lo indica, para no leerlo como un desplome.
- Facturación por ciudad.
- Gráfico combinado por categoría: la facturación en columnas y el ticket medio en línea, con eje secundario.
- Reparto de la facturación por segmento, en %. `ESTANDAR` incluye a los clientes sin segmento informado (D21).

![Dashboard: Comercial](images/15_dashboard_p1_comercial.png)

**2. Operaciones · SLA Logístico** (responde a la pregunta 2):
- KPIs: envíos (521), **% SLA sobre entregados (58,2 %)**, retraso medio de los entregados (0,85 días) y coste medio de envío.
- % de entregas a tiempo por operador, solo entregados, con el peor arriba: RápidoSur 47,1 %, la misma cifra que la pregunta 2.
- Envíos por estado.
- Detalle operador × ciudad con envíos, envíos entregados, % SLA, retraso y coste, ordenado de peor a mejor SLA.

![Dashboard: Operaciones SLA](images/16_dashboard_p2_operaciones_sla.png)

**3. Fidelización · Customer 360 RFM:**
- KPIs: clientes, LTV total, LTV medio (sobre los 130 clientes; los 7 sin compras cuentan 0 €) y recencia media (sobre los 123 con compras, porque sin compras no hay recencia).
- Reparto de clientes por segmento RFM (%).
- LTV acumulado por segmento.
- LTV medio por ciudad.
- Ranking de clientes por LTV.

![Dashboard: Fidelización RFM](images/17_dashboard_p3_fidelizacion_rfm.png)

**4. Calidad del Dato** (responde a la pregunta 4):
- Embudo de registros por etapa (Bronze → Silver) y su detalle en tabla.
- Incidencias por control, con el ID del control (`C..` clientes, `P..` pedidos) y separadas por **acción en Silver**: *Descartado* (el registro no pasa) o *Corregido* (pasa normalizado). Las filas *Total* no se cuentan como incidencias.

![Dashboard: Calidad del dato](images/18_dashboard_p4_calidad_dato.png)

### 12.3 El entregable `.pbix`

`powerbi/Iberian_Logistics.pbix` es **el mismo informe** en modo **Import**, con los datos de las 3 tablas Gold y de las 2 de calidad incluidos dentro del fichero. Se abre en Power BI Desktop **sin conexión a Fabric ni credenciales** y muestra los datos directamente (desviación D18).

- **Visuales:** el diseño de las 4 páginas lo genera la misma función `build_pbir` del notebook 02 que se despliega en Fabric, y las medidas DAX salen del mismo generador TMDL. Los visuales y las medidas son idénticos.
- **Datos:** son las **tablas del modelo exportadas desde Fabric**, no una copia calculada aparte:
  1. La última celda del notebook 02 escribe las 5 tablas en `Files/export_pbix` del Lakehouse: un CSV por tabla, ordenado por todas sus columnas para que el fichero sea reproducible, y su huella SHA-256.
  2. Los 5 CSV se descargan del Lakehouse tal cual. Se entregan en [`powerbi/export_fabric/`](powerbi/export_fabric/) para poder comprobarlos.
  3. Un script local de montaje (herramienta auxiliar, fuera de la entrega) comprueba que las cabeceras coinciden con el esquema del modelo y los incrusta en las tablas del modelo Import, con las mismas medidas y el mismo informe que genera el notebook 02. Las columnas enteras que tienen nulos salen en el CSV como decimales (`80.0`, `3.0`), porque `toPandas()` las convierte a `float`. El modelo las vuelve a tipar como enteros.
  4. Power BI Desktop actualiza el modelo con esos datos y lo guarda como `.pbix`.

Las huellas de los CSV de `powerbi/export_fabric/` son las mismas que imprimió Fabric al exportarlos (celda 6 del notebook 02, captura `14b`). Se pueden comprobar con `sha256sum powerbi/export_fabric/*.csv` o `Get-FileHash`:

| Tabla | Filas | SHA-256 (16 primeros caracteres) |
|---|---:|---|
| `gold_dm_sales_performance` | 297 | `b4b7789fe6da35ed` |
| `gold_dm_logistics_sla` | 107 | `0a263a81be0020f1` |
| `gold_dm_customer_360_rfm` | 130 | `b1761290d1bdb3a6` |
| `gold_dq_layer_funnel` | 8 | `6308b401a1d6f2c8` |
| `audit_bronze_quality` | 27 | `095bb15adfdfc378` |

Por eso las cifras del `.pbix` son las de Fabric:
- 486.699,89 € de facturación;
- 383 pedidos;
- 2.077 unidades;
- 58,2 % de SLA sobre entregados (RápidoSur 47,1 %);
- 130 clientes.

![.pbix abierto en Power BI Desktop: Comercial](images/19_pbix_ventas.png)

![.pbix: Operaciones SLA](images/20_pbix_sla.png)

![.pbix: Fidelización RFM](images/21_pbix_rfm.png)

![.pbix: Calidad del dato](images/22_pbix_calidad.png)

---

## 13. Problemas encontrados y soluciones

| Problema | Causa | Solución |
|---|---|---|
| `NoClassDefFoundError: Could not initialize class $default_...` en los executors | Fabric Runtime 2.0 (Spark 4.1 / Scala 2.13) no inicializa en los executors las clases definidas en el REPL de Scala | Cambiar el área de trabajo a **Runtime 1.3** (Spark 3.5 / Scala 2.12): *Configuración del área de trabajo → Spark → Entorno* |
| `Unable to generate an encoder for inner class $default_CustomerRaw` | En el REPL de Fabric las `case class` son clases internas, y el encoder necesita su instancia externa | Registrar el `$outer` real de cada clase con `OuterScopes.addOuterScope` (función auxiliar `registerOuter`) |
| `ClassCastException: SerializedLambda → Function1` | Las lambdas de Scala definidas en el REPL no se deserializan en los executors | Usar clases con nombre (`FilterFunction` / `MapFunction`) y `Encoders.product[T]` |
| `Task not serializable` (`DateTimeFormatter`) | `SilverRules` contenía un campo no serializable | Declararlo como `@transient private lazy val` |
| `Py4JError` en `getExecutorMemoryStatus().keySet().toArray` | Esa API de Scala no es accesible así desde Py4J | Usar `sc._jsc.sc().statusTracker().getExecutorInfos()` |
| Con el *Starter Pool*, el Driver y los 2 Executors salían en el **mismo nodo** (mismo *hostname*) | El *Starter Pool* de la capacidad Trial coloca todas las JVM de una sesión pequeña en una sola máquina | Crear el pool personalizado `Pool_3_Nodos_Small` (3 nodos fijos, sin autoescalado) y fijarlo como pool del área de trabajo. Como en Fabric cada nodo aloja un solo proceso Spark, el Driver y los 2 Executors quedan en 3 máquinas distintas (D2) |
| La API REST de la Spark UI (`/api/v1/applications/.../executors`) no responde JSON desde el notebook | En Fabric la Spark UI va detrás de un proxy autenticado | Leer el mapa executor → nodo del `BlockManager` del Driver (`getStorageStatus()`) |
| `IllegalArgumentException ... should be boolean` al leer la configuración con `spark.conf.get(clave, "no definido")` | Spark valida el valor por defecto contra el tipo de la clave | Función auxiliar `conf()` con `try/except` |
| V-Order desactivado en las tablas nuevas | Las áreas de trabajo nuevas usan el perfil de recursos `writeHeavy` | Activar `spark.sql.parquet.vorder.default` antes de escribir Gold (D20) |
| Fallo en el refresco del modelo Direct Lake: `Invalid object name 'dbo.gold_dm_sales_performance'` | El SQL analytics endpoint aún no había sincronizado las tablas recién recreadas | Llamar a `POST /sqlEndpoints/{id}/refreshMetadata` antes de refrescar el modelo (añadido al notebook 02) |
| `Language mismatch between source and target models is not supported` al poner el modelo de Fabric en español | Fabric no permite cambiar la cultura de un modelo semántico ya creado | El modelo de Fabric se queda en `en-US`. El servicio formatea los números según la configuración regional de cada usuario: en español se ve `486.699,89 €` (capturas 15–18). El `.pbix` usa `es-ES` |
| Un informe Direct Lake no se abre como `.pbix` sin el área de trabajo | Direct Lake lee los Delta de OneLake en vivo; fuera de Fabric no hay origen | Se entrega un `.pbix` en modo Import con los datos incluidos (D18) |
| Las tablas de `display()` y `%%sql` no se ven fuera de Fabric | Fabric guarda esas salidas como widgets interactivos | Las celdas clave imprimen también el resultado en texto, y las capturas 03–14 lo muestran |

---

## 14. Cómo reproducirlo

1. **Fabric:**
   1. Crea un área de trabajo con capacidad Trial.
   2. En *Configuración del área de trabajo → Ingeniería de datos/Ciencia → Configuración de Spark → Entorno*, selecciona **Runtime 1.3**.
   3. En *Configuración de Spark → Grupo*, crea un **pool nuevo** `Pool_3_Nodos_Small`: optimizado para memoria, tamaño *Small*, **escalado automático desactivado con 3 nodos** y asignación dinámica de executors desactivada. Márcalo como **pool predeterminado** del área de trabajo.
   4. Crea un Lakehouse `lh_iberian_logistics` con esquemas.
2. **Importa** los dos notebooks de [`notebooks/`](notebooks/) (*Importar → Cuaderno → Desde este equipo*) y asocia `lh_iberian_logistics` como Lakehouse predeterminado.
3. Ejecuta **`01_Medallion_Polyglot_Fabric`** con *Ejecutar todo* (la sesión tarda unos 3 minutos en arrancar el pool de 3 nodos). Genera los datos, Bronze, la auditoría, Silver (Scala), Gold, las 4 preguntas, las cifras de apoyo y el `OPTIMIZE`.
4. Ejecuta **`02_Deploy_PowerBI_DirectLake`**. Crea o actualiza el modelo `SM_Iberian_Logistics` y el informe `RPT_Iberian_Logistics_Dashboard`, imprime su URL y exporta las 5 tablas del modelo a `Files/export_pbix` (CSV con su SHA-256).
5. **Sin Fabric:** abre `powerbi/Iberian_Logistics.pbix` con Power BI Desktop. Ya trae los datos y no necesita conexión.

El pipeline es **idempotente**: borra y recrea todas las tablas y usa una semilla fija (42). Cada ejecución da exactamente las mismas cifras.

---

## 15. Conclusiones

- **Medallion como contrato de calidad:**
  - Bronze conserva el 100 % de lo recibido, incluso las líneas corruptas.
  - Silver aplica reglas explícitas y medibles: descarta el 27 % de los clientes y el 41 % de los pedidos, y resuelve los casi duplicados con una regla de supervivencia determinista.
  - Gold expone solo métricas de negocio fiables.
  - El embudo y la auditoría hacen visible y trazable cada descarte.
- **Polyglot con sentido:**
  - PySpark aporta agilidad en la ingesta y la agregación.
  - Scala `Dataset[T]` aporta seguridad de tipos en la capa donde viven las reglas de negocio: los errores de esquema salen al compilar, no en producción.
- **Fabric simplifica la parte de BI:**
  - Direct Lake lee directamente los Delta de OneLake, sin importar datos ni gestionar credenciales.
  - Todo el despliegue (modelo e informe) es código versionable (TMDL y PBIR).
  - El mismo código genera el `.pbix` que se entrega, con los datos exportados de Fabric.
- **Hallazgos de negocio:**
  - RápidoSur necesita un plan de mejora del SLA (47 % de sus entregas a tiempo).
  - El 39 % de la cartera está en riesgo de abandono y concentra el 30 % del LTV.
  - Bilbao · Moda y Barcelona · Deportes son las combinaciones que más facturan.
