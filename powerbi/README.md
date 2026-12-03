# Power BI · Iberian Logistics

## Abrir en local (sin Fabric)

1. Abre `Iberian_Logistics.pbip` con Power BI Desktop.
2. La primera vez aparece el aviso *"Algunas de las tablas tienen datos incompletos"*: pulsa **Actualizar ahora**.
3. Guarda (Ctrl+S). Desde entonces el proyecto abre ya con los datos cargados.

El modelo está en modo **Import** y los datos de las 5 tablas Gold van incrustados en las consultas M, así que no hace falta conexión a Fabric ni ningún fichero externo.

## Origen de los datos

`local_data/build_local_data.py` reproduce en Python el pipeline del notebook `01_Medallion_Polyglot_Fabric` (los mismos datos con semilla 42, las mismas reglas Bronze → Silver → Gold). Genera los CSV de `local_data/` y reescribe las particiones de `Iberian_Logistics.SemanticModel/definition/tables/*.tmdl`:

```
python powerbi/local_data/build_local_data.py
```

| Tabla | Filas |
|---|---|
| gold_dm_sales_performance | 297 |
| gold_dm_logistics_sla | 107 |
| gold_dm_customer_360_rfm | 130 |
| gold_dq_layer_funnel | 8 |
| audit_bronze_quality | 24 |

## Versión en Fabric (Direct Lake)

En Fabric, el notebook `02_Deploy_PowerBI_DirectLake` despliega el mismo informe sobre un modelo **Direct Lake** (`SM_Iberian_Logistics`) conectado al Lakehouse `lh_iberian_logistics`. Esta carpeta es la versión local del mismo informe.
