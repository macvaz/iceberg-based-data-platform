# Banco de España CRG Module I reference

The official [CRG external-use manual, version 01.11 (April 2025)](CRG-IE202001.pdf)
is stored here. The Banco de España source is
[CRG-IE202001.pdf](https://www.bde.es/f/webbde/INF/MenuVertical/Supervision/Normativa_y_criterios/informacion/ficheros/CRG-IE202001.pdf).

## What DI001 is for

DI001 is the operation-level record for direct and indirect risk data reported
by credit institutions operating under the freedom to provide services and by
mortgage lenders. For each live operation in those reporters' declarations, the
manual requires DI001. It identifies and describes the operation, with fields
such as operation code, product type, currency, residual term, guarantees, and
operation status.

DI001 complements rather than replaces the holder-level risk records:

- DI002 carries direct-risk amounts for each direct risk holder.
- DI003 carries indirect-risk amounts for each indirect risk holder/guarantor.

The manual lists DI001's layout in section 6.1.3 (page 28) and the per-operation
reporting requirement in section 5.1 (page 16). These record types apply to
different reporting populations: for example, payment and electronic-money
institutions use DI01B instead of DI001.
