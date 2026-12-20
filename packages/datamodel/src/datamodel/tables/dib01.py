
from commons.datamodel.definitions import ColumnDefinition, TableDefinition
from commons.datamodel.types import int8, int32, string

DIB01 = TableDefinition(
    name='DIB01',
    columns=(
        ColumnDefinition('codigo_entidad', string(), length=4),
        ColumnDefinition('proceso', int32(), length=6),
        ColumnDefinition('codigo_operacion', string(), length=60),
        ColumnDefinition('tipo_registro', string(), length=5),
        ColumnDefinition('tipo_declaracion', string(), length=1),
        ColumnDefinition('reservado_corr', string(), length=11),
        ColumnDefinition('reservado_notif', string(), length=75),
        ColumnDefinition('reservado', string(), length=348),
        ColumnDefinition('fecha_referencia', int32(), length=8),
        ColumnDefinition('numero_referencia', int8(), length=2),
        ColumnDefinition('nombre_entidad', string(), length=60),
    ),
    business_key=(
        'codigo_entidad',
        'proceso',
        'codigo_operacion',
    ),
    description='Registro de baja de los riesgos directos e indirectos.',
    partition_columns=(),
    format='iceberg'
)