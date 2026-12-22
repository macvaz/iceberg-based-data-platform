from commons.datamodel.definitions import (
    ColumnDefinition,
    RelationshipDefinition,
    RelationshipTarget,
    TableDefinition,
)
from commons.datamodel.types import int8, int32, int64, string

from datamodel.tables.raw.business_keys import HOLDER_LEVEL_BK, OPERATION_LEVEL_BK

DI003 = TableDefinition(
    name='DI003',
    columns=(
        ColumnDefinition('codigo_entidad', string(), length=4),
        ColumnDefinition('proceso', int32(), length=6),
        ColumnDefinition('codigo_operacion', string(), length=60),
        ColumnDefinition('codigo_titular_riesgo', string(), length=11),
        ColumnDefinition('tipo_registro', string(), length=5),
        ColumnDefinition('tipo_declaracion', string(), length=1),
        ColumnDefinition('reservado_corr', string(), length=11),
        ColumnDefinition('tipo_intervencion', string(), length=3),
        ColumnDefinition('indirecto_dispuesto_total', int64(), length=12),
        ColumnDefinition('indirecto_vencido', int64(), length=12),
        ColumnDefinition('indirecto_interes_mora', int64(), length=12),
        ColumnDefinition('indirecto_disponible', int64(), length=12),
        ColumnDefinition('reservado_notif', string(), length=75),
        ColumnDefinition('reservado', string(), length=286),
        ColumnDefinition('fecha_referencia', int32(), length=8),
        ColumnDefinition('numero_referencia', int8(), length=2),
        ColumnDefinition('nombre_entidad', string(), length=60),
    ),
    business_key=HOLDER_LEVEL_BK,
    relationships=(
        RelationshipDefinition(
            id='indirect',
            targets=(
                RelationshipTarget(
                    table='DI001',
                    join_fields=OPERATION_LEVEL_BK,
                ),
            ),
            attribution='holder',
        ),
    ),
    description='Registro de datos de los riesgos indirectos.',
    partition_columns=(),
    format='iceberg'
)
