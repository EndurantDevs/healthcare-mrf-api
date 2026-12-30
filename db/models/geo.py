# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""ORM declarations for ZIP geography, census profiles, LODES workplace, and Medicare enrollment stats."""

import os

from sqlalchemy import Column, DateTime, Float, Integer, PrimaryKeyConstraint, String

from db.connection import Base
from db.json_mixin import JSONOutputMixin

__all__ = (
    "GeoZipLookup",
    "GeoZipCensusProfile",
    "LODESWorkplaceAggregate",
    "MedicareEnrollmentCountyStats",
    "MedicareEnrollmentStats",
)


class GeoZipLookup(Base, JSONOutputMixin):
    __tablename__ = "geo_zip_lookup"
    __runtime_schema_sync__ = False
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("zip_code"),
        {
            "schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf",
            "extend_existing": True,
            "info": {"managed_immutable_storage": True},
        },
    )
    __my_index_elements__ = ["zip_code"]
    __my_additional_indexes__ = [
        {"index_elements": ("state",), "name": "geo_zip_lookup_state_idx"},
        {"index_elements": ("city_lower", "state"), "name": "geo_zip_lookup_city_state_idx"},
        {"index_elements": ("city_lower",), "name": "geo_zip_lookup_city_idx"},
        {"index_elements": ("latitude", "longitude"), "name": "geo_zip_lookup_lat_lng_idx"},
        {"index_elements": ("latitude", "longitude", "zip_code"), "name": "geo_zip_lookup_coordinates_idx"},
    ]
    zip_code = Column(String(5), nullable=False)
    city = Column(String(128))
    city_lower = Column(String(128))
    state = Column(String(2))
    state_name = Column(String(128))
    county_name = Column(String(128))
    county_code = Column(String(8))
    latitude = Column(Float)
    longitude = Column(Float)
    timezone = Column(String(64))
    population = Column(Integer)


class GeoZipCensusProfile(Base, JSONOutputMixin):
    __tablename__ = "geo_zip_census_profile"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("zip_code"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["zip_code"]

    zip_code = Column(String(5), nullable=False)
    total_population = Column(Integer)
    median_household_income = Column(Integer)
    bachelors_degree_or_higher_pct = Column(Float)
    employment_rate_pct = Column(Float)
    total_housing_units = Column(Integer)
    without_health_insurance_pct = Column(Float)
    total_employer_establishments = Column(Integer)
    business_employment = Column(Integer)
    business_payroll_annual_k = Column(Integer)
    total_households = Column(Integer)
    hispanic_or_latino = Column(Integer)
    hispanic_or_latino_pct = Column(Float)
    poverty_rate_pct = Column(Float)
    median_age = Column(Float)
    unemployment_rate_pct = Column(Float)
    labor_force_participation_pct = Column(Float)
    vacancy_rate_pct = Column(Float)
    median_home_value = Column(Integer)
    median_gross_rent = Column(Integer)
    commute_mean_minutes = Column(Float)
    commute_mode_drove_alone_pct = Column(Float)
    commute_mode_carpool_pct = Column(Float)
    commute_mode_public_transit_pct = Column(Float)
    commute_mode_walked_pct = Column(Float)
    commute_mode_worked_from_home_pct = Column(Float)
    broadband_access_pct = Column(Float)
    race_white_alone = Column(Integer)
    race_black_or_african_american_alone = Column(Integer)
    race_american_indian_and_alaska_native_alone = Column(Integer)
    race_asian_alone = Column(Integer)
    race_native_hawaiian_and_other_pacific_islander_alone = Column(Integer)
    race_some_other_race_alone = Column(Integer)
    race_two_or_more_races = Column(Integer)
    race_white_alone_pct = Column(Float)
    race_black_or_african_american_alone_pct = Column(Float)
    race_american_indian_and_alaska_native_alone_pct = Column(Float)
    race_asian_alone_pct = Column(Float)
    race_native_hawaiian_and_other_pacific_islander_alone_pct = Column(Float)
    race_some_other_race_alone_pct = Column(Float)
    race_two_or_more_races_pct = Column(Float)
    acs_white_alone_pct = Column(Float)
    acs_black_or_african_american_alone_pct = Column(Float)
    acs_american_indian_and_alaska_native_alone_pct = Column(Float)
    acs_asian_alone_pct = Column(Float)
    acs_native_hawaiian_and_other_pacific_islander_alone_pct = Column(Float)
    acs_some_other_race_alone_pct = Column(Float)
    acs_two_or_more_races_pct = Column(Float)
    acs_hispanic_or_latino_pct = Column(Float)
    updated_at = Column(DateTime)


class LODESWorkplaceAggregate(Base, JSONOutputMixin):
    __tablename__ = "lodes_workplace_aggregate"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("zcta_code", "year"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["zcta_code", "year"]
    __my_additional_indexes__ = [
        {"index_elements": ("year", "zcta_code"), "name": "lodes_year_zcta_idx"},
    ]

    zcta_code = Column(String(5), nullable=False)
    total_workers = Column(Integer, nullable=False, default=0)
    year = Column(Integer, nullable=False)
    updated_at = Column(DateTime)


class MedicareEnrollmentCountyStats(Base, JSONOutputMixin):
    __tablename__ = "medicare_enrollment_county_stats"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("county_fips", "year"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["county_fips", "year"]
    __my_additional_indexes__ = [
        {"index_elements": ("year", "county_fips"), "name": "medicare_county_year_fips_idx"},
    ]

    county_fips = Column(String(5), nullable=False)
    year = Column(Integer, nullable=False)
    part_d_beneficiaries = Column(Integer, nullable=False, default=0)
    total_beneficiaries = Column(Integer, nullable=False, default=0)
    updated_at = Column(DateTime)


class MedicareEnrollmentStats(Base, JSONOutputMixin):
    __tablename__ = "medicare_enrollment_stats"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("zcta_code", "year"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["zcta_code", "year"]
    __my_additional_indexes__ = [
        {"index_elements": ("year", "zcta_code"), "name": "medicare_zip_year_zcta_idx"},
    ]

    zcta_code = Column(String(5), nullable=False)
    year = Column(Integer, nullable=False)
    part_d_beneficiaries = Column(Integer, nullable=False, default=0)
    total_beneficiaries = Column(Integer, nullable=False, default=0)
    updated_at = Column(DateTime)
