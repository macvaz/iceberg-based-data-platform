from commons.datamodel.definitions import (
    ColumnDefinition,
    RelationshipDefinition,
    RelationshipTarget,
    TableDefinition,
)
from commons.datamodel.types import int8, int32, string

from datamodel.tables.raw.business_keys import OPERATION_LEVEL_BK

DI001 = TableDefinition(
    name='DI001',
    columns=(
        ColumnDefinition('codigo_entidad', string(), length=4),
        ColumnDefinition('proceso', int32(), length=6),
        ColumnDefinition('codigo_operacion', string(), length=60),
        ColumnDefinition('tipo_registro', string(), length=5),
        ColumnDefinition('tipo_declaracion', string(), length=1),
        ColumnDefinition('reservado_corr', string(), length=11),
        ColumnDefinition('tipo_producto', string(), length=3),
        ColumnDefinition('moneda', string(), length=3),
        ColumnDefinition('plazo_residual', string(), length=3),
        ColumnDefinition('tipo_garantia_real', string(), length=3),
        ColumnDefinition('cobertura_garantia_real', string(), length=3),
        ColumnDefinition('tipo_garantia_personal', string(), length=3),
        ColumnDefinition('cobertura_garantia_personal', string(), length=3),
        ColumnDefinition('situacion_operacion', string(), length=3),
        ColumnDefinition('reservado_notif', string(), length=75),
        ColumnDefinition('reservado', string(), length=324),
        ColumnDefinition('fecha_referencia', int32(), length=8),
        ColumnDefinition('numero_referencia', int8(), length=2),
        ColumnDefinition('nombre_entidad', string(), length=60),
    ),
    business_key=OPERATION_LEVEL_BK,
    relationships=(
        RelationshipDefinition(
            id='operation_has_holder',
            targets=(
                RelationshipTarget(
                    table='DI002',
                    join_fields=OPERATION_LEVEL_BK,
                ),
                RelationshipTarget(
                    table='DI003',
                    join_fields=OPERATION_LEVEL_BK,
                ),
            ),
            attribution='operation',
        ),
    ),
    description='Registro de datos de los riesgos directos e indirectos de las entidades de crédito que operen en régimen de libre prestación de servicios y de los prestamistas inmobiliarios.',
    partition_columns=(),
    format='iceberg'
)
