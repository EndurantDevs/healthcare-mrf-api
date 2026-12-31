# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Declarative host and path rules for hosting-platform classification."""

from __future__ import annotations

from dataclasses import dataclass


def _with_www(*bare_hosts: str) -> frozenset[str]:
    return frozenset(host for bare in bare_hosts for host in (bare, f"www.{bare}"))


@dataclass(frozen=True)
class _PlatformRule:
    platform: str
    hosts: frozenset[str] = frozenset()
    matching_hosts: tuple[str, ...] = ()
    host_suffixes: tuple[str, ...] = ()
    path_equals: tuple[str, ...] = ()
    path_stripped_equals: tuple[str, ...] = ()
    path_prefixes: tuple[str, ...] = ()
    path_not_prefixes: tuple[str, ...] = ()
    path_suffixes: tuple[str, ...] = ()
    path_contains_any: tuple[str, ...] = ()
    path_contains_all: tuple[str, ...] = ()
    path_regex: str | None = None
    min_path_segments: int = 0


_PRE_DIRECT_URL_RULES: tuple[_PlatformRule, ...] = (
    _PlatformRule("meritain_mrf_search", hosts=frozenset({"mrfsearch.meritain.com"})),
    _PlatformRule(
        "bcbsnc_aso_employer_search",
        hosts=_with_www("bcbsnc.com"),
        path_stripped_equals=("/policies-best-practices/machine-readable-files",),
    ),
    _PlatformRule("healthcarebluebook_mrf", hosts=frozenset({"mrf.healthcarebluebook.com"})),
    _PlatformRule(
        "magnacare_transparency_mrf",
        hosts=frozenset({"clm.magnacare.com"}),
        path_prefixes=("/transparency",),
    ),
    _PlatformRule("ebms_caa_directory", hosts=frozenset({"caa.ebms.com"})),
    _PlatformRule(
        "socrata_data_json_mrf_catalog",
        hosts=frozenset({"data.sccgov.org"}),
        path_equals=("/data.json",),
    ),
    _PlatformRule("sapphire", matching_hosts=("sapphiremrfhub.com",)),
    _PlatformRule(
        "healthsparq_direct_metadata",
        hosts=frozenset({"mrf.healthsparq.com"}),
        path_suffixes=("/latest_metadata.json",),
    ),
)

_POST_DIRECT_URL_RULES: tuple[_PlatformRule, ...] = (
    _PlatformRule("healthgram", hosts=frozenset({"mrf.healthgram.com"})),
    _PlatformRule("github_repo_mrf", hosts=frozenset({"github.com"}), min_path_segments=2),
    _PlatformRule(
        "humana_pct_file_list",
        hosts=frozenset({"developers.humana.com"}),
        path_contains_any=("cost-transparency", "healthplan-price-transparency"),
    ),
    _PlatformRule(
        "humana_pct_file_list",
        hosts=frozenset({"developers.humana.com"}),
        path_suffixes=("/resource/pctfileslist", "/resource/getdata"),
    ),
    _PlatformRule(
        "fchn_payor_search",
        hosts=_with_www("fchn.com"),
        path_prefixes=("/machine-readable-files", "/payorsearch"),
    ),
    _PlatformRule("html_mrf_links", hosts=_with_www("ehptransparency.org")),
    _PlatformRule(
        "insightba_html_mrf_links",
        hosts=_with_www("insightba.net"),
        path_contains_any=("transparency-in-coverage",),
    ),
    _PlatformRule(
        "midlandschoice_mrf",
        hosts=frozenset({"api.midlandschoice.com"}),
        path_prefixes=("/mrf",),
    ),
    _PlatformRule(
        "viva_health_mrf",
        hosts=_with_www("vivahealth.com"),
        path_prefixes=("/mrf", "/files/mrf/viva-health-commercial-"),
    ),
    _PlatformRule(
        "anthem_s3_mrf",
        hosts=_with_www("anthem.com", "empireblue.com", "healthlink.com", "unicaremass.com"),
        path_contains_any=("/machine-readable-file/search",),
    ),
    _PlatformRule(
        "hcsc_asomrf_landing",
        hosts=_with_www("hcsc.com"),
        path_contains_any=("transparency-in-coverage",),
    ),
    _PlatformRule(
        "bcbs_global_solutions_mrf",
        hosts=_with_www("bcbsglobalsolutions.com"),
        path_contains_any=("transparency-in-coverage",),
    ),
    _PlatformRule(
        "bcbs_global_solutions_mrf",
        hosts=frozenset({"groupadmin.bcbsglobalsolutions.com"}),
        path_prefixes=("/transparency-in-coverage",),
    ),
    _PlatformRule(
        "point32_azure_mrf_directory",
        hosts=_with_www("harvardpilgrim.org", "tuftshealthplan.com"),
        path_contains_any=("machine-readable-files",),
    ),
    _PlatformRule(
        "point32_azure_mrf_directory",
        hosts=_with_www("massgeneralbrighamhealthplan.org"),
        path_contains_any=("transparency",),
    ),
    _PlatformRule(
        "kaiser_hawaii_mrf_inventory",
        hosts=frozenset({"healthy.kaiserpermanente.org"}),
        path_equals=("/hawaii/front-door/machine-readable",),
    ),
    _PlatformRule(
        "kaiser_mrf_inventory",
        hosts=frozenset({"healthy.kaiserpermanente.org"}),
        path_contains_any=("machine-readable",),
    ),
    _PlatformRule("html_delegated_mrf_links", hosts=_with_www("pbaclaims.com"), path_prefixes=("/mrfs",)),
    _PlatformRule(
        "html_delegated_mrf_links",
        hosts=frozenset({"healthy.kaiserpermanente.org", "www.kaiserpermanente.org"}),
        path_contains_any=("machine-readable",),
    ),
    _PlatformRule(
        "html_delegated_mrf_links",
        hosts=_with_www("alliedbenefit.com"),
        path_contains_any=("transparency",),
    ),
    _PlatformRule(
        "html_delegated_mrf_links",
        hosts=_with_www("webtpa.com"),
        path_contains_any=("rights-protections",),
    ),
    _PlatformRule(
        "html_delegated_mrf_links",
        hosts=_with_www("healthnet.com"),
        path_contains_any=("transparency-files",),
    ),
    _PlatformRule(
        "html_delegated_mrf_links",
        hosts=_with_www("bcbsnd.com", "gravie.com"),
        path_contains_any=("transparency-in-coverage",),
    ),
    _PlatformRule(
        "html_delegated_mrf_links",
        hosts=_with_www("lacare.org"),
        path_contains_any=("transparency-coverage-machine-readable-files",),
    ),
    _PlatformRule(
        "html_delegated_mrf_links",
        hosts=_with_www("priorityhealth.com"),
        path_prefixes=("/landing/transparency",),
    ),
    _PlatformRule(
        "html_delegated_mrf_links",
        hosts=_with_www("mvphealthcare.com", "hnas.com", "anglehealth.com"),
        path_contains_any=("machine-readable-files",),
    ),
    _PlatformRule(
        "html_delegated_mrf_links",
        hosts=_with_www("novahealthcare.com"),
        path_prefixes=("/resources/mrf",),
    ),
    _PlatformRule(
        "html_delegated_mrf_links",
        hosts=_with_www("apatpa.com"),
        path_contains_all=("disclosures", "american-plan-administrators"),
    ),
    _PlatformRule(
        "html_delegated_mrf_links",
        hosts=_with_www("simplepayhealth.com"),
        path_equals=("", "/"),
    ),
    _PlatformRule("html_delegated_mrf_links", hosts=frozenset({"transparency.abadmin.com"})),
    _PlatformRule(
        "payercompass_mrf",
        hosts=frozenset({"mrf.payercompass.com"}),
        host_suffixes=(".mrf.payercompass.com",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("molinamarketplace.com"),
        path_contains_any=("pricingtransparency",),
    ),
    _PlatformRule(
        "oscar_s3_monthly_toc",
        hosts=_with_www("hioscar.com"),
        path_contains_any=("transparency-in-coverage-files",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("thealliance.health"),
        path_contains_any=("transparency-in-coverage-cms-9915-machine-readable-files",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("alamedaalliance.org"),
        path_contains_any=("pricing-transparency",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("arkansasbluecross.com", "healthadvantage-hmo.com", "modahealth.com"),
        path_contains_any=("machine-readable-files",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("amerihealthcaritas.com"),
        path_contains_any=("price-transparency",),
    ),
    _PlatformRule("html_mrf_links", hosts=frozenset({"sisconosurprise.com"}), path_prefixes=("/ppo/",)),
    _PlatformRule("html_mrf_links", hosts=frozenset({"caa.imagine360.com"}), path_suffixes=("/index.html",)),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("ccok.com"),
        path_contains_any=("/price-transparency/machine-readable",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("uofmhealthplan.org"),
        path_contains_any=("price-transparency-and-interoperability",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=frozenset({"services.phpni.com"}),
        path_prefixes=("/machine-readable-files/files/",),
    ),
    _PlatformRule(
        "healthspace_machine_readable_files",
        hosts=frozenset({"portal.90degreebenefits.com"}),
        path_prefixes=("/memberportal/machinereadablefiles",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=frozenset({"transparency-in-coverage.collectivehealth.com"}),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("selecthealth.org"),
        path_contains_any=("machine-readable-data",),
    ),
    _PlatformRule("html_mrf_links", hosts=_with_www("emihealth.com"), path_prefixes=("/machinereadables",)),
    _PlatformRule("direct_toc", hosts=_with_www("peakhealth.org"), path_regex=r"[_-]index\.zip$"),
    _PlatformRule("html_mrf_links", hosts=_with_www("peakhealth.org"), path_prefixes=("/transparency",)),
    _PlatformRule(
        "html_mrf_links",
        hosts=frozenset({"eldoradocomputing.hosted-by-files.com"}),
        path_prefixes=("/centivopublic",),
    ),
    _PlatformRule(
        "html_mrf_links_mixed_directories",
        hosts=frozenset({"boonchapman-mrf.zakipointhealth.com"}),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("boonchapman.com", "talltreeadmin.com"),
        path_contains_any=("machine-readable-files",),
    ),
    _PlatformRule(
        "wordpress_elfinder_mrf_links",
        hosts=_with_www("ebam.com"),
        path_contains_any=("machine-readable-files",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("motivhealth.com"),
        path_contains_any=("machinereadablefiles",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("cbabluevt.com"),
        path_contains_any=("employer-resources",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=frozenset({"tuition.ebpabenefits.com", "www.ebpabenefits.com", "ebpabenefits.com"}),
        path_contains_any=("machine-readable-file",),
    ),
    _PlatformRule(
        "healthez_benefits_mrf",
        hosts=_with_www("healthezbenefits.com"),
        path_prefixes=("/plandocuments",),
    ),
    _PlatformRule(
        "pacificsource_azure_mrf_listing",
        hosts=frozenset({"mrf.pacificsource.com"}),
        path_prefixes=("/file/visit",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=frozenset(
            {
                "sawus2prdticmrfhma.z5.web.core.windows.net",
                "sawus2prdticmrfhma.blob.core.windows.net",
                "sawus2prdticmrfrgaut.z5.web.core.windows.net",
                "sawus2prdticmrfrgaut.blob.core.windows.net",
            }
        ),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("sanfordhealthplan.com"),
        path_contains_any=("transparency-in-coverage-rule",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("optimahealth.com", "scrippshealthplan.com"),
        path_contains_any=("transparency-in-coverage",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("healthpartners.com"),
        path_contains_any=("transparency",),
    ),
    _PlatformRule(
        "sutter_health_plan_sitecore",
        hosts=_with_www("sutterhealthplan.org"),
        path_contains_any=("healthcare-cost-transparency", "technical-information"),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("sharphealthplan.com"),
        path_contains_any=("api-access-for-developers",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("group-health.com", "wpshealth.com", "westernhealth.com"),
        path_contains_any=("price-transparency",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("chorushealthplans.org", "mclarenhealthplan.org", "ucare.org"),
        path_contains_any=("transparency-in-coverage",),
    ),
    _PlatformRule(
        "ghcscw_azure_mrf_listing",
        hosts=_with_www("ghcscw.com"),
        path_contains_any=("transparency-in-coverage",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("uhealthplan.utah.edu"),
        path_contains_any=("machine-readable-data",),
    ),
    _PlatformRule("html_mrf_links", hosts=frozenset({"stmercycaremrf.z14.web.core.windows.net"})),
    _PlatformRule("html_mrf_links", hosts=frozenset({"files.myplancentral.com"}), path_prefixes=("/tic/toc",)),
    _PlatformRule(
        "healthplan_html_mrf_links",
        hosts=_with_www("healthplan.org"),
        path_prefixes=("/machine_readable_files", "/multiplan_mrfs"),
    ),
    _PlatformRule(
        "healthplan_html_mrf_links",
        hosts=_with_www("healthplan.org"),
        path_suffixes=("_mrfs",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("firstchoicenext.com", "amerihealthcaritasnext.com"),
        path_prefixes=("/json",),
    ),
    _PlatformRule(
        "avmed_html_mrf_links",
        hosts=_with_www("avmed.org"),
        path_prefixes=("/en/for-developers",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("centene.com"),
        path_contains_any=("price-transparency-files",),
    ),
    _PlatformRule(
        "bcbsal_html_mrf_links",
        hosts=_with_www("bcbsal.org"),
        path_prefixes=("/web/tcr",),
    ),
    _PlatformRule("html_mrf_links", hosts=_with_www("bcbsks.com"), path_prefixes=("/mrf",)),
    _PlatformRule("html_mrf_links", hosts=_with_www("bcbsm.com"), path_prefixes=("/mrf/index",)),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www(
            "bcbsms.com",
            "southcarolinablues.com",
            "asuris.com",
            "regence.com",
            "capitalhealth.com",
            "sidecarhealth.com",
        ),
        path_contains_any=("transparency-in-coverage",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("bcbsil.com", "bcbsmt.com", "bcbsnm.com", "bcbsok.com", "bcbstx.com")
        | frozenset({"individual.carefirst.com"}),
        path_contains_any=("machine-readable-file",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("bluecrossnc.com"),
        path_contains_any=("transparency-coverage-mrf", "machine-readable-files"),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("bluecrossvt.org", "floridablue.com", "metroplus.org"),
        path_contains_any=("machine-readable-files",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("cdphp.com"),
        path_contains_any=("machine-readable-pricing-data-files",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("healthoptions.org"),
        path_contains_any=("policies-notices",),
    ),
    _PlatformRule("html_mrf_links", hosts=_with_www("bswhealthplan.com"), path_prefixes=("/transparency",)),
    _PlatformRule(
        "html_mrf_links",
        hosts=frozenset({"chppayment.christushealth.org"}),
        path_prefixes=("/documents/atex",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=frozenset({"ebu.intermountainhealthcare.org"}),
        path_prefixes=("/selecthealth/transparencyincoverage",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("wellsense.org"),
        path_prefixes=("/about-us/interoperability",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("securityhealth.org"),
        path_prefixes=("/insurance-resources/json",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("nhpri.org"),
        path_contains_any=("price-transparency-machine-readable-files",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=frozenset({"transparency.connecticare.com", "transparency.emblemhealth.com"}),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("pehp.org", "groupadministrators.com"),
        path_contains_any=("machinereadablefiles",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("curative.com"),
        path_contains_any=("transparency-in-coverage-rates",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=frozenset({"mrf.mmsanalytics.com"}),
        path_suffixes=("/",),
    ),
    _PlatformRule(
        "hmsa_monthly_toc",
        hosts=_with_www("hmsa.com"),
        path_contains_any=("transparency-in-coverage-machine-readable-files",),
    ),
    _PlatformRule(
        "triples_mtt_api",
        hosts=_with_www("salud.grupotriples.com"),
        path_contains_any=("transparency-in-coverage-machine-readable-files",),
    ),
    _PlatformRule(
        "triples_mtt_api",
        hosts=_with_www("salud.grupotriples.com"),
        path_prefixes=("/en/wp-json/app/v1/mtt", "/wp-json/app/v1/mtt"),
    ),
    _PlatformRule(
        "uha_monthly_toc",
        hosts=_with_www("uhahealth.com"),
        path_contains_any=("transparency-in-coverage",),
    ),
    _PlatformRule("uha_monthly_toc", hosts=frozenset({"app.uhahealth.com"}), path_prefixes=("/mrf",)),
    _PlatformRule("providence_mrf_api", hosts=frozenset({"mrfhub.providencehealthplan.com"})),
    _PlatformRule("lacare_s3_listing", hosts=frozenset({"transparency.lacare.org"})),
    _PlatformRule(
        "bcbsri_azure_mrf_listing",
        hosts=_with_www("bcbsri.com"),
        path_prefixes=("/developers",),
    ),
    _PlatformRule(
        "hostedjson_azure_mrf_listing",
        hosts=frozenset({"hostedjson.z5.web.core.windows.net", "hostedjson.blob.core.windows.net"}),
    ),
    _PlatformRule(
        "hostedjson_azure_mrf_listing",
        hosts=_with_www("cchealth.org"),
        path_contains_any=("transparency-in-coverage",),
    ),
    _PlatformRule("html_mrf_links", hosts=_with_www("alliantplans.com"), path_prefixes=("/json/pt/",)),
    _PlatformRule("html_mrf_links", hosts=_with_www("aultcare.com"), path_contains_any=("price-transparency",)),
    _PlatformRule("json_mrf_directory_links", hosts=_with_www("bcbst.com"), path_prefixes=("/tcr",)),
    _PlatformRule("webtpa_mrf_api", hosts=frozenset({"price-transparency.webtpa.com"})),
    _PlatformRule(
        "cmstic_file_info",
        hosts=_with_www("ibx.com", "amerihealth.com", "amerihealthnj.com"),
        path_prefixes=("/cmstic", "/cmsticsvc/", "/developer-resources"),
    ),
)

_POST_CMSTIC_URL_RULES: tuple[_PlatformRule, ...] = (
    _PlatformRule(
        "html_delegated_mrf_links",
        hosts=_with_www("reliancematrix.com"),
        path_contains_any=("transparency-in-coverage",),
    ),
    _PlatformRule(
        "html_mrf_with_healthcarebluebook",
        hosts=frozenset({"www.myhealthbenefits.com"}),
        path_prefixes=("/myhealthbenefits/home/mrfs",),
    ),
    _PlatformRule(
        "html_mrf_with_healthcarebluebook",
        matching_hosts=("lucenthealth.com",),
        path_prefixes=("/transparency-in-coverage",),
    ),
    _PlatformRule(
        "html_mrf_with_healthcarebluebook",
        hosts=_with_www("hpitpa.com"),
        path_contains_any=("transparency-in-coverage-machine-readable-files",),
    ),
    _PlatformRule(
        "auxiant_wordpress",
        hosts=frozenset({"transparency.auxiant.com"}),
        path_not_prefixes=("/wp-admin/", "/wp-content/", "/wp-includes/"),
    ),
    _PlatformRule(
        "mymedicalshopper_talon_bounded",
        hosts=_with_www("mymedicalshopper.com"),
        path_prefixes=("/mrf-search/diversified-group",),
    ),
    _PlatformRule(
        "mymedicalshopper_talon",
        hosts=_with_www("mymedicalshopper.com"),
        path_prefixes=("/mrf-search/", "/mrf/"),
    ),
    _PlatformRule(
        "asr_health_benefits",
        hosts=frozenset({"www.asrhealthbenefits.com"}),
        path_prefixes=("/mrf", "/umbraco/surface/mrfdownload", "/home/umbraco/surface/mrfdownload"),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("paisc.com"),
        path_contains_any=("machine-readable-files",),
    ),
    _PlatformRule(
        "html_mrf_links",
        hosts=_with_www("redirecthealth.com"),
        path_contains_any=("machine-readable-data",),
    ),
    _PlatformRule(
        "blueadvantage_html_mrf_links",
        hosts=_with_www("blueadvantagearkansas.com"),
        path_contains_any=("machine-readable-files",),
    ),
    _PlatformRule(
        "html_delegated_mrf_links",
        hosts=_with_www("geha.com"),
        path_prefixes=("/transparency-in-coverage",),
    ),
    _PlatformRule(
        "uhc_public_blobs",
        hosts=frozenset({"transparency-in-coverage.uhc.com", "transparency-in-coverage.optum.com"}),
    ),
    _PlatformRule(
        "uhc_provider_mrf_files",
        hosts=frozenset({"providermrf.uhc.com"}),
        path_prefixes=("/ifp", "/cs", "/api/files/ui/", "/api/stream/ui/"),
    ),
    _PlatformRule("bcbsma_monthly_tocs", hosts=frozenset({"transparency-in-coverage.bluecrossma.com"})),
    _PlatformRule(
        "bcbswy_hmhs_monthly_toc",
        hosts=_with_www("bcbswy.com"),
        path_contains_any=("machine-readable-files",),
    ),
    _PlatformRule(
        "bcbsmn_monthly_toc",
        hosts=_with_www("bluecrossmn.com"),
        path_contains_any=("transparency-coverage-machine-readable-files",),
    ),
    _PlatformRule(
        "upmc_monthly_toc",
        hosts=_with_www("upmchealthplan.com"),
        path_contains_any=("transparency-in-coverage/mrf",),
    ),
    _PlatformRule(
        "cigna_static_mrf_lookup",
        matching_hosts=("cigna.com",),
        path_contains_any=("machine-readable", "/static/mrf/"),
    ),
    _PlatformRule("healthsparq", matching_hosts=("healthsparq.com",)),
    _PlatformRule(
        "json_mrf_directory_links",
        path_suffixes=("_directory.json",),
        path_contains_any=("mrf", "tcr", "toc", "aso"),
    ),
    _PlatformRule(
        "aetna_health1",
        matching_hosts=("health1.aetna.com", "health1.firsthealth.com", "health1.meritain.com"),
    ),
    _PlatformRule("highmark_hmhs", matching_hosts=("mrfdata.hmhs.com",)),
)
