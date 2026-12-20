"""Domains and official CIR codes for the aggregated risk table."""

from commons.datamodel.definitions import DomainValue

V = DomainValue

# Tipo de producto/operación
PRODUCT_TYPE_VALUES = (
    V("V19", "Securities lent: the reporting institution transfers full ownership of securities to the "
             "borrower, who commits to return securities of the same class without any outlay other than fees."),
    V("V24", "Trade credit with recourse: credit granted against collection rights (bills or other documents) "
             "arising from deferred payment on sales of goods or services, where the assignor keeps substantially "
             "all risks and rewards, or where, if neither transferred nor retained, the institution does not "
             "control the cash flows. Direct risk is attributed to the assignor."),
    V("V27", "Trade credit without recourse: same basis as V24, but the assignor transfers substantially all "
             "risks and rewards to the institution, or, if neither transferred nor retained, the institution "
             "gains control of the cash flows. Direct risk is attributed to the party obliged to pay the "
             "collection rights."),
    V("V32", "Financial credit: loan that is not trade credit, finance lease or reverse repo, in any form: "
             "credit accounts, overdrafts, credit cards, financial bills, reverse mortgages, pension or "
             "payroll advances, etc."),
    V("V51", "Finance lease (lessee): the lessee acquires substantially all risks and rewards of ownership of "
             "the leased asset; includes the lessee's instalments and the residual value of the contract."),
    V("V53", "Reverse repurchase agreement (temporary acquisition of assets): financing granted to the "
             "direct-risk holder in exchange for securities or gold acquired under a repurchase agreement "
             "with non-optional resale, or received under a securities loan."),
    V("V54", "Debt securities: bond or other negotiable security that creates or acknowledges a debt for "
             "its issuer, in certificates or book entries."),
    V("V55", "Financial guarantees: operation guaranteeing a debt of the direct-risk holder."),
    V("V62", "Forward deposits: the institution commits to give the direct-risk holder, on a given date, "
             "a loan or deposit at a specified interest rate and term."),
    V("V63", "Non-financial guarantees and bonds provided: any guarantee or bond other than financial "
             "guarantees in which the institution assumes the risk of default by the direct-risk holder, "
             "such as bid bonds, performance bonds and other technical, import or export guarantees."),
    V("V67", "Irrevocable documentary credits: irrevocable commitment to pay a debt of the direct-risk "
             "holder against delivery of documents."),
    V("V68", "Undrawn amount in other commitments: undrawn amount in the direct-risk holder's multipurpose "
             "global risk policies, guarantee lines, documentary credit lines and credit by drawdowns."),
)

# Naturaleza de la intervención en la operación
INVOLVEMENT_TYPE_VALUES = (
    V("T11", "Direct-risk holder: the report holder is the primary obligor of the loan, the issuer of the "
             "debt securities, the person on whose operations a financial guarantee or other guarantee/bond "
             "was granted, or the counterparty in the remaining commitments and securities loans."),
    V("T19", "Guarantor: the report holder has guaranteed, stood surety for or counter-guaranteed an "
             "operation, unless it consists of financial or commercial bills."),
    V("T22", "Commitment of signature on bills: the report holder, without being a direct-risk holder, has "
             "committed its signature on the financial or commercial bills through which the operation "
             "is instrumented."),
)

# Solidario/colectivo
JOINT_COLLECTIVE_VALUES = (
    V("T33", "Joint and several (solidario): the holder is jointly liable for the operation with other "
             "persons. The report also states the number of joint participants."),
    V("T34", "Collective (colectivo): the holder is collectively liable. In operations with general or "
             "limited partnerships, EIGs and EEIGs, the partners and members are also reportable as "
             "collective holders. The report also states the number of collective participants."),
)

# Moneda
CURRENCIES_VALUES = (
    V("EUR", "Euro"),
    V("GBP", "Pound sterling"),
    V("SEK", "Swedish krona"),
    V("DKK", "Danish krone"),
    V("NOK", "Norwegian krone"),
    V("USD", "US dollar"),
    V("CAD", "Canadian dollar"),
    V("JPY", "Japanese yen"),
    V("CHF", "Swiss franc"),
    V("999", "Other currencies"),
)

# Plazo residual
RESIDUAL_MATURITY_VALUES = (
    V("L08", "Up to three months"),
    V("L09", "More than three months and up to one year"),
    V("L10", "More than one year and up to five years"),
    V("L06", "More than five years"),
    V("L07", "Undetermined maturity"),
)

# Tipo de garantía real principal
MAIN_COLLATERAL_TYPE_VALUES = (
    V("G13", "Pledge / financial assets: operation with collateral where the assets received are debt "
             "instruments, equity instruments or other financial assets."),
    V("G19", "No collateral: operation with no real guarantee."),
    V("G20", "Real estate mortgage: operation secured by an ordinary or maximum-amount mortgage on "
             "real estate assets."),
    V("G21", "Other collateral: operation with a real guarantee other than the above, such as "
             "registration in the Register of Instalment Sales of Movable Goods or a ship mortgage."),
)

# Tipo de garantía personal principal (additional to that of the direct-risk holders)
MAIN_PERSONAL_GUARANTEE_VALUES = (
    V("G01", "Public administrations guarantee: operation guaranteed or re-guaranteed by a public "
             "administration."),
    V("G10", "Other personal guarantees: operation guaranteed by a person other than the direct-risk "
             "holders and other than those covered by the remaining values."),
    V("G33", "Guarantee by an institution reporting to the CIR."),
    V("G22", "CESCE or public companies whose main activity is credit insurance or guarantee."),
)

# Cobertura de garantía real principal / garantía personal principal
GUARANTEE_COVERAGE_VALUES = (
    V("E14", "Full: the guarantee covers the entire drawn and undrawn risk."),
    V("E15", "Partial: the guarantee covers only part of the drawn and undrawn risk."),
)

# Situación de la operación
OPERATION_STATUS_VALUES = (
    V("I16", "Operation restructured under Royal Decree-law 6/2012: not classified as written off or in a "
             "creditors' agreement, restructured or reunified under RDL 6/2012, and (i) with amounts unpaid "
             "before the restructuring still pending collection, and (ii) since then with no unpaid amounts "
             "or unpaid amounts pending collection aged 90 days or less."),
    V("I17", "Refinancing operation, refinanced or restructured for other reasons: not classified as written "
             "off or in a creditors' agreement, used in a refinancing or refinanced/restructured (except under "
             "RDL 6/2012), and (i) with amounts unpaid before the restructuring still pending collection, and "
             "(ii) since then with no unpaid amounts or unpaid amounts pending collection aged 90 days or less."),
    V("I18", "Operation included in a creditors' agreement: operation arising from a creditors' agreement "
             "where, after court approval, the debtor is meeting the agreed payments or has later defaults "
             "aged 90 days or less."),
    V("I19", "Other situations with default between more than 90 days and up to four years: operation not "
             "covered by other values, with unpaid or defaulted amounts, where between more than 90 days and "
             "four years have passed since the first default."),
    V("I20", "Other situations with default of more than four years: operation not covered by other values, "
             "with unpaid or defaulted amounts, where more than four years have passed since the first default."),
    V("I21", "Operation written off (en suspenso): operation accounted for as failed because of the "
             "client's insolvency, provided it has unpaid or defaulted amounts older than 90 days."),
)
