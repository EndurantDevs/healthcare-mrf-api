use super::*;

#[derive(Debug, Deserialize)]
pub(super) struct JsonCode {
    #[serde(deserialize_with = "deserialize_json_code_text")]
    pub(super) code: String,
    #[serde(rename = "type", deserialize_with = "deserialize_json_code_text")]
    pub(super) code_type: String,
}

#[derive(Debug, Deserialize)]
pub(super) struct JsonDrug {
    pub(super) unit: JsonDrugUnit,
    #[serde(rename = "type", deserialize_with = "deserialize_json_retained_string")]
    pub(super) drug_type: String,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub(super) enum JsonDrugUnit {
    Number(Number),
    String(JsonRetainedString),
}

impl JsonDrugUnit {
    pub(super) fn into_canonical_decimal(
        self,
        profile_evidence: &mut JsonProfileEvidence,
    ) -> io::Result<String> {
        match self {
            Self::Number(unit) => {
                profile_evidence.invalidate_v2("CMS JSON v2 drug unit must be a string");
                positive_decimal(unit.as_str(), "drug unit")
            }
            Self::String(unit) => {
                profile_evidence.invalidate_v3("CMS JSON v3 drug unit must be a number");
                nonnegative_decimal(&unit.0, "drug unit")
            }
        }
    }
}

#[derive(Debug, Deserialize)]
pub(super) struct JsonService {
    #[serde(deserialize_with = "deserialize_json_retained_string")]
    pub(super) description: String,
    pub(super) code_information: FanoutVec<JsonCode>,
    #[serde(default)]
    pub(super) drug_information: Option<JsonDrug>,
    pub(super) standard_charges: FanoutVec<JsonCharge>,
}

#[derive(Debug, Deserialize)]
pub(super) struct JsonCharge {
    #[serde(deserialize_with = "deserialize_json_retained_string")]
    pub(super) setting: String,
    #[serde(
        default,
        deserialize_with = "deserialize_optional_json_retained_string"
    )]
    pub(super) billing_class: Option<String>,
    #[serde(default)]
    pub(super) modifier_code: Option<FanoutVec<JsonRetainedString>>,
    #[serde(default)]
    pub(super) gross_charge: Option<Number>,
    #[serde(default)]
    pub(super) discounted_cash: Option<Number>,
    #[serde(default)]
    pub(super) minimum: Option<Number>,
    #[serde(default)]
    pub(super) maximum: Option<Number>,
    #[serde(
        default,
        deserialize_with = "deserialize_optional_json_retained_string"
    )]
    pub(super) additional_generic_notes: Option<String>,
    #[serde(default)]
    pub(super) payers_information: Option<FanoutVec<JsonPayer>>,
}

#[derive(Debug, Deserialize)]
pub(super) struct JsonPayer {
    #[serde(deserialize_with = "deserialize_json_retained_string")]
    pub(super) payer_name: String,
    #[serde(deserialize_with = "deserialize_json_retained_string")]
    pub(super) plan_name: String,
    #[serde(deserialize_with = "deserialize_json_retained_string")]
    pub(super) methodology: String,
    #[serde(default)]
    pub(super) standard_charge_dollar: Option<Number>,
    #[serde(default)]
    pub(super) standard_charge_percentage: Option<Number>,
    #[serde(
        default,
        deserialize_with = "deserialize_optional_json_retained_string"
    )]
    pub(super) standard_charge_algorithm: Option<String>,
    #[serde(default)]
    pub(super) estimated_amount: Option<Number>,
    #[serde(default)]
    pub(super) median_amount: Option<Number>,
    #[serde(default, rename = "10th_percentile")]
    pub(super) percentile_10: Option<Number>,
    #[serde(default, rename = "90th_percentile")]
    pub(super) percentile_90: Option<Number>,
    #[serde(
        default,
        deserialize_with = "deserialize_optional_json_retained_string"
    )]
    pub(super) count: Option<String>,
    #[serde(
        default,
        deserialize_with = "deserialize_optional_json_retained_string"
    )]
    pub(super) additional_payer_notes: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct JsonModifier {
    #[serde(deserialize_with = "deserialize_json_retained_string")]
    pub(super) code: String,
    #[serde(deserialize_with = "deserialize_json_retained_string")]
    pub(super) description: String,
    #[serde(
        default,
        deserialize_with = "deserialize_optional_json_retained_string"
    )]
    pub(super) setting: Option<String>,
    pub(super) modifier_payer_information: FanoutVec<JsonModifierPayer>,
}

#[derive(Debug, Deserialize)]
pub(super) struct JsonModifierPayer {
    #[serde(deserialize_with = "deserialize_json_retained_string")]
    pub(super) payer_name: String,
    #[serde(deserialize_with = "deserialize_json_retained_string")]
    pub(super) plan_name: String,
    #[serde(deserialize_with = "deserialize_json_retained_string")]
    pub(super) description: String,
}
