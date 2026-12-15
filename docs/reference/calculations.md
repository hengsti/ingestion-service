# Calculations reference

Add derived values to a route with `"calculations": [...]`. Each calculation reads fields
**by fixed name**, so map your payload to these names first, all with `"type": "float"`.

```json
"fields": {
  "temp_c":       { "pointer": "/temperature", "type": "float" },
  "rel_hum_perc": { "pointer": "/humidity",    "type": "float" }
},
"calculations": ["dew_point", "absolute_humidity"]
```

## Available calculations

| Name | Needs fields | Adds field | At 20 °C / 50 % RH |
|---|---|---|---|
| `dew_point` | `temp_c`, `rel_hum_perc` | `dew_point_c` | 9.25 |
| `dew_point_depression` | `temp_c`, `rel_hum_perc` | `dew_point_depression_c` (air minus dew point) | 10.75 |
| `heat_index` | `temp_c`, `rel_hum_perc` | `heat_index_c` (feels-like) | 19.36 |
| `absolute_humidity` | `temp_c`, `rel_hum_perc` | `absolute_humidity_g_m3` | 8.64 |
| `humidity_ratio` | `temp_c`, `rel_hum_perc`, `pressure_hpa` | `humidity_ratio_g_kg` | 7.26 (at 1013.25 hPa) |
| `surface_temp_at_80rh` | `temp_c`, `rel_hum_perc` | `surface_temp_at_80rh_c`: a wall colder than this reaches 80 % RH (mould risk) | 12.63 |
| `iaq` | `gas_ohm`, `rel_hum_perc` | `iaq_score` (0–100, **higher is better**) and `iaq_text` | 95.83 at 50 kΩ |
| `apparent_power` | `voltage_v`, `current_a` | `apparent_power_va` | – |
| `estimated_power_factor` | `voltage_v`, `current_a`, `power_w` | `estimated_power_factor` (0–1) | – |

## Rules

- A calculation's output name must not already exist as a field or tag.
- Each calculation can be listed once per route.
- Invalid input **rejects the message**: `rel_hum_perc` outside (0, 100], `temp_c` at or below
  −273.15, `gas_ohm` ≤ 0, negative voltage/current, `pressure_hpa` below vapor pressure.
- `iaq` skips its output while an optional boolean field `warmed_up` is `false` (gas sensor
  still heating up).
- `estimated_power_factor` is omitted below 1 VA or when the readings don't add up (> 1).

## Formulas

<details>
<summary>Show formulas</summary>

| Output | Formula |
|---|---|
| Dew point | Magnus: α = ln(RH/100) + 17.27·T/(237.7+T); Td = 237.7·α/(17.27−α) |
| Vapor pressure e (hPa) | 6.112·exp(17.67·T/(T+243.5))·RH/100 |
| Absolute humidity | 216.7·e/(T+273.15) |
| Humidity ratio | 621.98·e/(p−e) |
| Surface temp at 80 % | x = ln(e/(0.8·6.112)); 243.5·x/(17.67−x) |
| Heat index | NOAA: Steadman below 80 °F, otherwise Rothfusz with low/high-humidity adjustments |
| IAQ score | humidity part (max 25, best at 38–42 % RH) + gas part (0–75, linear over 5–50 kΩ, clamped) |
| Apparent power | V·I |
| Power factor | \|P\| / (V·I) |

`iaq_text` is `Air quality is …` with **Good**, **Moderate**, **Unhealthy for Sensitive
Groups**, **Unhealthy**, **Very Unhealthy** or **Hazardous**, from (100 − score)·5 against
the thresholds 51 / 151 / 176 / 201 / 301.

</details>
