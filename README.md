# Spatiotemporal Patterns of Industrial Fishing Pressure Near Peru's EEZ Boundary
 
Who fishes along the edge of Peru's Exclusive Economic Zone (EEZ), with what gear, and when? This project looks at one patch of ocean split by the boundary and compares both sides of the line across 2024 using satellite-tracked (AIS) fishing activity from Global Fishing Watch.
 
**In short:** about 98% of the fishing hours detected in the study area fall (narrowly) *outside* the EEZ. Almost all of those come from Chinese-flagged vessels, mostly squid jiggers, concentrated in two short seasons.
 
<p align="center">
  <img src="outputs/maps/yearly_heatmap.png" width="650" alt="Heatmap of 2024 fishing activity. Activity is intense southwest of the EEZ boundary and sparse inside it.">
</p>
<p align="center"><em>Fishing hours per 0.1° cell in 2024. Blue: EEZ boundary. Red: study area. The colour scale is logarithmic, ln(1 + hours), so the brightest cells hold roughly 500 hours and the darkest almost none.</em></p>
 
## Key numbers
 
| 2024, study area only | Outside EEZ | Inside EEZ |
|---|---:|---:|
| Apparent fishing hours | ~84,100 | ~2,070 |
| Share of all hours | 97.6% | 2.4% |
| Top flag | China (94.6%) | Peru (65%) |
| Second flag | Spain (4.0%) | Ecuador (29%) |
| Main gear | Squid jiggers (81%) | Purse seines (88%) |
| Busiest month | April (~34,100 h) | February (~840 h) |
 
## Study area
 
<p align="center">
  <img src="outputs/maps/area_of_study.png" width="850" alt="Study area shown on a world map and on a map of the Peruvian coast">
</p>
 
The box covers 14.3–18.5°S and 76–80.7°W. I chose it because it holds water on both sides of the boundary and shows activity on both sides for most of the year. Slightly more than half of it (~57%) lies inside the EEZ, so the contrast above is not caused by the box favouring the high seas. Per unit area, detected activity outside is roughly 50 times higher.
 
## Findings
 
### 1. The boundary is visible in the data, but the fleet is not pressed against all of it
 
Heavy activity stops at or before the EEZ line along its whole length in the study area. How close it gets varies:
 
- **North (around 15–16°S):** high activity runs right up to the line.
- **Centre and south:** the brightest cells sit a few tens of kilometres offshore of the line, with a quieter strip in between.
 
So the pattern is not simply vessels queuing at the border. The legal boundary clearly matters, but the location of the hotspot probably also reflects where the squid are.
 
Chinese-flagged vessels logged only about 7 fishing hours inside the EEZ all year, against ~79,550 outside. This dataset therefore shows **no sign of large-scale incursion**. It cannot rule out vessels that switched off or falsified their AIS.
 
### 2. Two different fisheries sit side by side
 
<p align="center">
  <img src="outputs/figures/gear_pie.png" width="850" alt="Gear types: squid jiggers dominate outside the EEZ, purse seines dominate inside">
</p>
 
Outside, 81% of hours are squid jigging. Inside, 88% are purse seining, more than half of it classed as tuna seining. The two fleets appear to target different species, so this is not evidence of direct competition for the same catch.
 
It also means **hours are not a measure of catch**. A jigger can fish all night while a purse seiner makes a short set, so "41 times more hours" does not mean 41 times more fish.
 
### 3. Pressure comes in pulses
 
<p align="center">
  <img src="outputs/figures/monthy_bar.png" width="600" alt="Monthly fishing hours inside and outside the EEZ, with peaks in April to May and September to October">
</p>
 
- **Outside:** April, May, September and October account for about 82% of the year's hours. April alone is about 40%.
- **Inside:** activity peaks from January to March, when the outside fleet is comparatively small.
- **June to August:** Chinese activity nearly disappears (under 300 h in total) and Spanish vessels become the main presence (~3,100 h).
 
An annual average hides all of this. Monitoring effort in this area would matter most in two windows of about two months each.
 
<details>
<summary><strong>More charts: monthly share and activity by flag</strong></summary>
<br>
<p align="center">
  <img src="outputs/figures/monthly_bar_norm.png" width="700" alt="Monthly share of fishing hours inside and outside the EEZ">
</p>
 
The inside share is highest in March (~26%), but mainly because outside activity collapsed that month. Inside hours were actually higher in February.
 
<p align="center">
  <img src="outputs/figures/foreign_presence_months.png" width="700" alt="Monthly fishing hours by flag, outside and inside the EEZ">
</p>
 
The two panels use very different scales: the outside axis reaches 35,000 hours, the inside axis about 550.
 
</details>
 
### 4. Peru's own waters are not fished by Peru alone
 
| Outside EEZ | Hours | Inside EEZ | Hours |
|---|---:|---|---:|
| China | 79,551 | Peru | 1,346 |
| Spain | 3,355 | Ecuador | 602 |
| Russia | 383 | Nicaragua | 67 |
| Ecuador | 222 | Panama | 39 |
| Portugal | 195 | Spain | 9 |
 
About a third of the hours inside the EEZ come from foreign-flagged vessels, mostly Ecuadorian. The data does not say whether they were licensed, so this should not be read as illegal fishing.
 
## What this does and doesn't show
 
**Supported by the data:** fishing pressure next to Peru's EEZ is far higher than inside it, dominated by one flag and one gear type, and strongly seasonal.
 
**Not shown:** that this fishing is illegal, or that it harms Peruvian stocks. Fishing on the high seas is generally lawful. Squid do cross the boundary, so heavy fishing outside could affect what is available inside, but testing that would need catch and stock data.
 
**Main caveats:**
 
- **Peruvian fishing is probably undercounted.** Many smaller vessels do not carry AIS, and the box only touches a short stretch of coast.
- **Squid jigger hours may be overstated.** Global Fishing Watch notes that slow or stationary vessels can be misread as fishing.
- **Cells on the boundary lean "outside".** Each 0.1° cell (~11 km) is assigned by its southwest corner, so cells cut by the line are mostly counted as outside.
- **One year, one box.** These results describe 2024 in this area, not a trend or the whole EEZ. The 2024 vessel classifications are also provisional.
 
Further known issues with the dataset are in [`data/limitations.txt`](data/limitations.txt).
 
## Method
 
| Step | Script | What it does |
|---|---|---|
| 1 | `src/01_clean.py` | Crops the 12 monthly global files to the study area and adds country names |
| 2 | `src/02_validate.py` | Fixes types and flags invalid coordinates, flags, hours and duplicates |
| 3 | `src/03_merge.py` | Combines the months into one dataset |
| 4 | `src/04_analysis.py` | Labels each cell inside or outside the EEZ and totals hours by month, country and gear |
 
Charts, maps and commentary are in [`notebooks/exploration.ipynb`](notebooks/exploration.ipynb). Built with pandas, geopandas, shapely, matplotlib and pycountry.
 
## Project structure
 
The data subfolders are not included in the repository. The source files are linked below.
 
```
project-root/
 
    data/
        eez/
        raw/
        processed/
        processed_validated/
        final/
        limitations.txt
    notebooks/
    outputs/
        figures/
        maps/
    src/
    venv/
    README.md
```
 
## Sources
 
- **Dataset citation:** Global Fishing Watch. 2025. Global Apparent Fishing Effort Dataset, Version 3.0. [doi:10.5281/zenodo.14982712](https://doi.org/10.5281/zenodo.14982712)
- **Peruvian EEZ shape citation:** https://www.marineregions.org/
 
