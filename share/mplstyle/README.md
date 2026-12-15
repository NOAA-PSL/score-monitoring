# Publication figure styles (matplotlib)

These styles follow AMS and AGU journal requirements first, then University of Colorado Boulder branding, then CIRES branding. They can be reused in any project.

| Style | Sets |
| --- | --- |
| `ams_agu_cu_cires` | Fonts, sizes, line weights, colors, dash patterns, colormap, export settings |
| `ams_single`, `ams_intermediate`, `ams_double`, `ams_full` | AMS widths of 19, 27, 33 and 39 picas (3.17, 4.5, 5.5 and 6.5 in) |
| `agu_single`, `agu_full` | AGU (Wiley) widths of 80 and 180 mm |

![Example](example.png)

## Use in another project

Install the styles once for your user account, then use them by name in any project and environment:

```bash
python bin/export_mplstyle
```

```python
import matplotlib.pyplot as plt

plt.style.use(["ams_agu_cu_cires", "ams_single"])  # base style, then a width
```

Alternatively, run `bin/export_mplstyle --dest path/to/other/repo/styles` to copy the files into another repository and use them by path.

## What the styles set

| Rule | Source |
| --- | --- |
| One standard font: Helvetica or Arial, then their metric clones (Nimbus Sans, Liberation Sans), then CU Boulder's Helvetica Neue and its secondary typeface Noto Serif; CIRES's Inter or Roboto only if none of these is installed | AMS; CU Boulder (Helvetica Neue, Arial substitute, Noto Serif secondary); CIRES |
| 8 pt text at final size, 7 pt legends | Legible at the AMS single-column width of 3.17 in |
| All lines at least 0.25 pt | AMS |
| Figures drawn at journal width (width styles), no tight bounding box | AMS, AGU (submit figures at final size) |
| Six line colors, each with its own dash pattern; any two differ by ΔE ≥ 20 under protanopia, deuteranopia and tritanopia; contrast ≥ 3:1 on white | AMS and AGU accessibility; CU Boulder colors (Black, Sky Blue, Accessible Gold, Dark Gray, Dark Blue) |
| CU Gold (#CFB87C) only for fills | CU Boulder: CU Gold fails contrast on white |
| Default colormap colorCET Gouldian (`cet_CET_L20`, needs `import colorcet`); no rainbow or jet | AMS (Stauffer et al. 2015), AGU, CIRES; Kovesi (2015) |
| Vector PDF by default, fonts embedded as TrueType; 600 ppi raster | AMS |

## What you still have to do

These rules can't be set in a style sheet. `src/coupled_reanalysis_saf_s2s/figures.py` checks or does most of them for this project.

- Don't put titles or figure numbers inside figures; they go in the caption (AGU).
- Label panels (a), (b), … in lowercase (AGU).
- Use equal-area map projections, draw labeled latitude and longitude gridlines, and add a scale bar; state in the caption how far the scale departs from the bar away from the projection center (AGU).
- Draw surface elevation contours from ETOPO 2022 (NOAA NCEI, doi:10.25921/fd45-gt74) as the map background instead of stock coastlines, and cite ETOPO 2022 in the caption. Until ETOPO 2022 can be downloaded, a Natural Earth land and coastline background is allowed if the caption labels it as preliminary (`figures.add_map_background`).
- Use colorCET colour maps ([colorcet.com](https://colorcet.com), `colorcet`; Kovesi 2015): sequential Gouldian (`CET_L20`), diverging blue-white-yellow for color-vision deficiencies (`CET_CBD1`).
- Don't use hatched or patterned fills (AMS). Mark significance with stippling or contours.
- Write units with negative exponents (W m$^{-2}$, not W/m$^2$) (AMS).
- State the map projection and the statistics (test, confidence level, sample size, period) in the caption. Caption labels are "FIG. 1." for AMS and "Figure 1." for AGU.

The CU Boulder colors and typefaces come from colorado.edu/brand, and the CIRES colors and fonts from the CIRES style guide (ciresconnect.colorado.edu/cires-style-guide).
