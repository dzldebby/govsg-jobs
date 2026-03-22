"""
agency_mapping.py — Singapore Government Agency Name Variant Mapping
=====================================================================
Defines AGENCY_MAPPING: a dictionary mapping raw agency name variants
(abbreviations, common names, rebranded names, typos) to their canonical
full legal names.

Sources used to compile this mapping:
  - Careers@Gov job listings (https://careers.gov.sg)
  - Singapore Government Directory (https://www.sgdi.gov.sg)
  - Public sector restructuring announcements

Maintenance:
  - When a new agency variant appears in the Bronze data, add it here.
  - When agencies merge/rebrand, add the old name as a variant mapping
    to the new canonical name, and add a comment with the date/reference.
  - Do NOT delete old variants — they may still appear in historical data.

Format:
  "Raw variant (as appears in source)": "Canonical full legal name"
"""

from typing import Dict

AGENCY_MAPPING: Dict[str, str] = {

    # ------------------------------------------------------------------ #
    # Smart Nation & Technology
    # ------------------------------------------------------------------ #
    "GovTech":                                  "Government Technology Agency",
    "Govtech":                                  "Government Technology Agency",
    "GTA":                                      "Government Technology Agency",
    "Government Technology Agency (GovTech)":   "Government Technology Agency",
    "GOVTECH":                                  "Government Technology Agency",
    "GovTech Singapore":                        "Government Technology Agency",

    "IMDA":                                     "Infocomm Media Development Authority",
    "Infocomm Media Development Authority":     "Infocomm Media Development Authority",
    "IDA":                                      "Infocomm Media Development Authority",  # pre-merger name, kept for history

    # ------------------------------------------------------------------ #
    # Finance & Revenue
    # ------------------------------------------------------------------ #
    "MOF":                                      "Ministry of Finance",
    "Ministry of Finance":                      "Ministry of Finance",

    "IRAS":                                     "Inland Revenue Authority of Singapore",
    "Inland Revenue Authority of Singapore":    "Inland Revenue Authority of Singapore",

    "MAS":                                      "Monetary Authority of Singapore",
    "Monetary Authority of Singapore":          "Monetary Authority of Singapore",

    # ------------------------------------------------------------------ #
    # Health
    # ------------------------------------------------------------------ #
    "MOH":                                      "Ministry of Health",
    "Ministry of Health":                       "Ministry of Health",
    "Ministry of Health Holdings":              "Ministry of Health Holdings",
    "MOHH":                                     "Ministry of Health Holdings",

    "HSA":                                      "Health Sciences Authority",
    "Health Sciences Authority":                "Health Sciences Authority",

    "NHGP":                                     "National Healthcare Group Polyclinics",
    "TTSH":                                     "Tan Tock Seng Hospital",
    "SGH":                                      "Singapore General Hospital",
    "NUH":                                      "National University Hospital",
    "KKH":                                      "KK Women's and Children's Hospital",
    "CGH":                                      "Changi General Hospital",
    "NTFGH":                                    "Ng Teng Fong General Hospital",
    "SKH":                                      "Sengkang General Hospital",
    "IMH":                                      "Institute of Mental Health",

    # ------------------------------------------------------------------ #
    # Education
    # ------------------------------------------------------------------ #
    "MOE":                                      "Ministry of Education",
    "Ministry of Education":                    "Ministry of Education",

    "NUS":                                      "National University of Singapore",
    "NTU":                                      "Nanyang Technological University",
    "SMU":                                      "Singapore Management University",
    "SUSS":                                     "Singapore University of Social Sciences",
    "SUTD":                                     "Singapore University of Technology and Design",
    "SIT":                                      "Singapore Institute of Technology",

    "SkillsFuture Singapore":                   "SkillsFuture Singapore",
    "SSG":                                      "SkillsFuture Singapore",

    "A*STAR":                                   "Agency for Science, Technology and Research",
    "ASTAR":                                    "Agency for Science, Technology and Research",
    "Agency for Science, Technology and Research": "Agency for Science, Technology and Research",

    # ------------------------------------------------------------------ #
    # Home Affairs & Security
    # ------------------------------------------------------------------ #
    "MHA":                                      "Ministry of Home Affairs",
    "Ministry of Home Affairs":                 "Ministry of Home Affairs",

    "SPF":                                      "Singapore Police Force",
    "Singapore Police Force":                   "Singapore Police Force",

    "SCDF":                                     "Singapore Civil Defence Force",
    "Singapore Civil Defence Force":            "Singapore Civil Defence Force",

    "ICA":                                      "Immigration & Checkpoints Authority",
    "Immigration & Checkpoints Authority":      "Immigration & Checkpoints Authority",
    "Immigration and Checkpoints Authority":    "Immigration & Checkpoints Authority",

    "CNB":                                      "Central Narcotics Bureau",

    # ------------------------------------------------------------------ #
    # Defence
    # ------------------------------------------------------------------ #
    "MINDEF":                                   "Ministry of Defence",
    "Ministry of Defence":                      "Ministry of Defence",
    "Ministry of Defense":                      "Ministry of Defence",

    "DSTA":                                     "Defence Science and Technology Agency",
    "Defence Science and Technology Agency":    "Defence Science and Technology Agency",
    "Defense Science and Technology Agency":    "Defence Science and Technology Agency",

    "ST Engineering":                           "ST Engineering",
    "Singapore Technologies Engineering":       "ST Engineering",

    # ------------------------------------------------------------------ #
    # Manpower & Labour
    # ------------------------------------------------------------------ #
    "MOM":                                      "Ministry of Manpower",
    "Ministry of Manpower":                     "Ministry of Manpower",

    "WDA":                                      "Workforce Singapore",       # rebranded
    "WSG":                                      "Workforce Singapore",
    "Workforce Singapore":                      "Workforce Singapore",

    "NTUC":                                     "NTUC",
    "NTUC FairPrice":                           "NTUC FairPrice",
    "Income Insurance":                         "Income Insurance",           # rebranded from NTUC Income

    # ------------------------------------------------------------------ #
    # National Development & Infrastructure
    # ------------------------------------------------------------------ #
    "MND":                                      "Ministry of National Development",
    "Ministry of National Development":         "Ministry of National Development",

    "HDB":                                      "Housing & Development Board",
    "Housing & Development Board":              "Housing & Development Board",
    "Housing and Development Board":            "Housing & Development Board",

    "URA":                                      "Urban Redevelopment Authority",
    "Urban Redevelopment Authority":            "Urban Redevelopment Authority",

    "BCA":                                      "Building and Construction Authority",
    "Building and Construction Authority":      "Building and Construction Authority",

    "PUB":                                      "PUB, Singapore's National Water Agency",
    "PUB Singapore":                            "PUB, Singapore's National Water Agency",

    "NParks":                                   "National Parks Board",
    "National Parks Board":                     "National Parks Board",

    "LTA":                                      "Land Transport Authority",
    "Land Transport Authority":                 "Land Transport Authority",

    "JTC":                                      "JTC Corporation",
    "JTC Corporation":                          "JTC Corporation",

    # ------------------------------------------------------------------ #
    # Trade & Enterprise
    # ------------------------------------------------------------------ #
    "MTI":                                      "Ministry of Trade and Industry",
    "Ministry of Trade and Industry":           "Ministry of Trade and Industry",

    "EDB":                                      "Economic Development Board",
    "Economic Development Board":               "Economic Development Board",

    "ESG":                                      "Enterprise Singapore",
    "Enterprise Singapore":                     "Enterprise Singapore",
    "Enterprise SG":                            "Enterprise Singapore",

    "STB":                                      "Singapore Tourism Board",
    "Singapore Tourism Board":                  "Singapore Tourism Board",

    "CAAS":                                     "Civil Aviation Authority of Singapore",
    "Civil Aviation Authority of Singapore":    "Civil Aviation Authority of Singapore",

    "MPA":                                      "Maritime and Port Authority of Singapore",
    "Maritime and Port Authority of Singapore": "Maritime and Port Authority of Singapore",

    # ------------------------------------------------------------------ #
    # Social Services & Community
    # ------------------------------------------------------------------ #
    "MSF":                                      "Ministry of Social and Family Development",
    "Ministry of Social and Family Development": "Ministry of Social and Family Development",

    "MCCY":                                     "Ministry of Culture, Community and Youth",
    "Ministry of Culture, Community and Youth": "Ministry of Culture, Community and Youth",

    "NCSS":                                     "National Council of Social Service",
    "National Council of Social Service":       "National Council of Social Service",

    # ------------------------------------------------------------------ #
    # Environment & Sustainability
    # ------------------------------------------------------------------ #
    "MSE":                                      "Ministry of Sustainability and the Environment",
    "Ministry of Sustainability and the Environment": "Ministry of Sustainability and the Environment",
    "MEWR":                                     "Ministry of Sustainability and the Environment",  # former name

    "NEA":                                      "National Environment Agency",
    "National Environment Agency":              "National Environment Agency",

    "SFA":                                      "Singapore Food Agency",
    "Singapore Food Agency":                    "Singapore Food Agency",

    # ------------------------------------------------------------------ #
    # Foreign Affairs & Law
    # ------------------------------------------------------------------ #
    "MFA":                                      "Ministry of Foreign Affairs",
    "Ministry of Foreign Affairs":              "Ministry of Foreign Affairs",

    "MinLaw":                                   "Ministry of Law",
    "Ministry of Law":                          "Ministry of Law",

    "AGC":                                      "Attorney-General's Chambers",
    "Attorney-General's Chambers":              "Attorney-General's Chambers",
    "Attorney General's Chambers":              "Attorney-General's Chambers",

    # ------------------------------------------------------------------ #
    # PMO & Central Agencies
    # ------------------------------------------------------------------ #
    "PMO":                                      "Prime Minister's Office",
    "Prime Minister's Office":                  "Prime Minister's Office",

    "CSC":                                      "Civil Service College",
    "Civil Service College":                    "Civil Service College",

    "PSD":                                      "Public Service Division",
    "Public Service Division":                  "Public Service Division",

    "PSC":                                      "Public Service Commission",
    "Public Service Commission":                "Public Service Commission",

    "SingStat":                                 "Department of Statistics Singapore",
    "DOS":                                      "Department of Statistics Singapore",
    "Department of Statistics":                 "Department of Statistics Singapore",
    "Department of Statistics Singapore":       "Department of Statistics Singapore",

    "NLB":                                      "National Library Board",
    "National Library Board":                   "National Library Board",

    "NHB":                                      "National Heritage Board",
    "National Heritage Board":                  "National Heritage Board",
}
