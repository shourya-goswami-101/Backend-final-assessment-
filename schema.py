"""Object definitions shared by the pipelines and the mock APIs."""
S, F, B, D, T = "string", "double", "boolean", "date", "datetime"
def _f(spec): return {"Id": "id", **spec, "CreatedDate": T}

SALESFORCE = {
    "Account": _f({"Name": S, "Website": S, "Industry": S, "AnnualRevenue": F}),
    "Contact": _f({"AccountId": S, "FirstName": S, "LastName": S, "Email": S}),
    "Opportunity": _f({"AccountId": S, "Name": S, "StageName": S, "Amount": F, "CloseDate": D}),
    "Lead": _f({"Company": S, "LastName": S, "Status": S, "IsConverted": B}),
    "Task": _f({"Subject": S, "Status": S, "ActivityDate": D}),
    "Case": _f({"AccountId": S, "Subject": S, "Status": S, "IsClosed": B}),
    "Product2": _f({"Name": S, "ProductCode": S, "IsActive": B}),
    "PricebookEntry": _f({"Product2Id": S, "UnitPrice": F, "IsActive": B}),
    "Contract": _f({"AccountId": S, "Status": S, "StartDate": D}),
    "Asset": _f({"AccountId": S, "Name": S, "Price": F}),
    "Campaign": _f({"Name": S, "Status": S, "Budget": F}),
}

# HubSpot: resource -> (API path, columns as ClickHouse types)
def _h(path, **cols):
    return path, {"id": "String", **{k: f"Nullable({v})" for k, v in cols.items()},
                  "updated_at": "String"}

HUBSPOT = {
    "contacts": _h("objects/contacts", email="String", firstname="String", lastname="String"),
    "companies": _h("objects/companies", name="String", domain="String"),
    "deals": _h("objects/deals", dealname="String", amount="Float64", dealstage="String",
                pipeline="String", company_id="String"),
    "tickets": _h("objects/tickets", subject="String", hs_pipeline_stage="String"),
    "line_items": _h("objects/line_items", name="String", quantity="Float64", price="Float64"),
    "engagements": _h("objects/notes", hs_note_body="String"),
    "pipelines": _h("pipelines/deals", label="String"),
    "owners": _h("owners", email="String"),
}
