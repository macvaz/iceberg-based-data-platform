from commons.datamodel.definitions import ColumnDefinition, TableDefinition
from commons.datamodel.types import int8, int32, string

ZI990 = TableDefinition(
    name='ZI990',
    columns=(
        ColumnDefinition('codigo_entidad', string(), length=4),
        ColumnDefinition('proceso', int32(), length=6),
        ColumnDefinition('tipo_registro', string(), length=5),
        ColumnDefinition('reservado_notif', string(), length=75),
        ColumnDefinition('reservado', string(), length=420),
        ColumnDefinition('tipo_declaracion', string(), length=1),
        ColumnDefinition('fecha_referencia', int32(), length=8),
        ColumnDefinition('numero_referencia', int8(), length=2),
        ColumnDefinition('nombre_entidad', string(), length=60),
    ),
    business_key=(
        'codigo_entidad',
        'proceso',
    ),
    description='Registro de comunicación de finalización de la declaración de datos de la entidad sujeta a declaración reducida.',
    partition_columns=(),
    format='iceberg'
)