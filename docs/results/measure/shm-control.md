### M1 on Conlyns-MacBook-Pro.local

baseline: f08fe59; grpc: 97144e8. Median (min–max) over the repeats.

| Cell | Metric | baseline | grpc | Verdict |
|---|---|---|---|---|
| - | Delivery, same laptop, p50 (ms) | 7.12 (6.06–7.44) | 6.41 (6.07–6.65) | no clear difference |
| - | Delivery, same laptop, p99 (ms) | 43.2 (42.8–45.8) | 37 (31.5–40) | **grpc lower (1.17×)** |
| - | Delivery, other laptops, p50 (ms) | 7.22 (6.91–7.24) | 6.35 (6.21–6.35) | **grpc lower (1.14×)** |
| - | Delivery, other laptops, p99 (ms) | 38.2 (35.9–45.6) | 36.2 (30.4–37.8) | no clear difference |
| - | Stale reads (%) | 0.0657 (0.0191–0.104) | 0.0845 (0.0751–0.103) | no clear difference |
| - | Writes achieved, all writers (per s) | 120 (120–120) | 120 (120–120) | no clear difference |
| - | Largest writer lag (ms) | 27.1 (15.3–55.9) | 12 (10.9–14.2) | **grpc lower (2.26×)** |
| - | CPU while writing, median peer (cores) | 0.249 (0.244–0.276) | 0.228 (0.205–0.228) | **grpc lower (1.09×)** |
| - | Sync traffic while writing (KB/s) | 769 (765–779) | 768 (765–769) | no clear difference |
| - | Concurrent overwrites (%) | 0.113 (0.029–0.242) | 0.17 (0.0709–0.227) | no clear difference |
| - | Converged after the last write (s) | 0.0128 (0.0125–0.0144) | 0.0142 (0.0117–0.0151) | no clear difference |

### M4 on Cameron-Laptop

baseline: f08fe59; grpc: 97144e8. Median (min–max) over the repeats.

| Cell | Metric | baseline | grpc | Verdict |
|---|---|---|---|---|
| v8192-b1-r100 | Delivery, same laptop, p50 (ms) | 0.93 (0.918–0.945) | 0.948 (0.947–0.952) | **grpc higher (1.02×)** |
| v8192-b1-r100 | Delivery, same laptop, p99 (ms) | 3.18 (2.7–3.99) | 4.43 (3.83–4.49) | no clear difference |
| v8192-b1-r100 | Stale reads (%) | 0.104 (0.0833–0.104) | 0.0417 (0.0208–0.125) | no clear difference |
| v8192-b1-r100 | Writes achieved, all writers (per s) | 100 (100–100) | 100 (100–100) | no clear difference |
| v8192-b1-r100 | Largest writer lag (ms) | 4.95 (4.53–11.5) | 7.72 (4.01–8.47) | no clear difference |
| v8192-b1-r100 | CPU while writing, median peer (cores) | 0.158 (0.143–0.159) | 0.144 (0.133–0.153) | no clear difference |
| v8192-b1-r100 | Sync traffic while writing (KB/s) | 1621 (1610–1624) | 1621 (1608–1621) | no clear difference |
| v8192-b1-r100 | Converged after the last write (s) | 0.000754 (0.000743–0.00105) | 0.00108 (0.000739–0.00116) | no clear difference |
| v65536-b1-r100 | Delivery, same laptop, p50 (ms) | 1.17 (1.16–1.17) | 1.16 (1.15–1.17) | no clear difference |
| v65536-b1-r100 | Delivery, same laptop, p99 (ms) | 56.1 (55.3–56.4) | 54.6 (54.1–59) | no clear difference |
| v65536-b1-r100 | Stale reads (%) | 0.333 (0.313–0.458) | 0.354 (0.354–0.417) | no clear difference |
| v65536-b1-r100 | Writes achieved, all writers (per s) | 100 (100–100) | 100 (100–100) | no clear difference |
| v65536-b1-r100 | Largest writer lag (ms) | 25 (21.3–26.7) | 26 (25.4–27.6) | no clear difference |
| v65536-b1-r100 | CPU while writing, median peer (cores) | 0.236 (0.235–0.253) | 0.239 (0.238–0.247) | no clear difference |
| v65536-b1-r100 | Sync traffic while writing (KB/s) | 12229 (12133–12232) | 12216 (12133–12233) | no clear difference |
| v65536-b1-r100 | Converged after the last write (s) | 0.00114 (0.00104–0.00115) | 0.000987 (0.000855–0.00112) | no clear difference |
| v65536-b1-r1000 | Delivery, same laptop, p50 (ms) | 1.32 (1.32–1.35) | 1.3 (1.29–1.3) | **grpc lower (1.02×)** |
| v65536-b1-r1000 | Delivery, same laptop, p99 (ms) | 108 (101–116) | 101 (98.6–113) | no clear difference |
| v65536-b1-r1000 | Stale reads (%) | 7.02 (6.21–8.02) | 6.39 (5.83–7.58) | no clear difference |
| v65536-b1-r1000 | Writes achieved, all writers (per s) | 1000 (1000–1000) | 1000 (1000–1000) | no clear difference |
| v65536-b1-r1000 | Largest writer lag (ms) | 57.8 (56.8–59.6) | 54.3 (53.3–61.2) | no clear difference |
| v65536-b1-r1000 | CPU while writing, median peer (cores) | 0.897 (0.888–0.948) | 0.916 (0.913–0.93) | no clear difference |
| v65536-b1-r1000 | Sync traffic while writing (KB/s) | 12425 (12420–12430) | 12428 (12425–12430) | no clear difference |
| v65536-b1-r1000 | Converged after the last write (s) | 0.00119 (0.00104–0.00135) | 0.00123 (0.000957–0.00132) | no clear difference |
| v65536-b16-r10 | Delivery, same laptop, p50 (ms) | 10.4 (10.1–10.5) | 10.3 (9.92–10.3) | no clear difference |
| v65536-b16-r10 | Delivery, same laptop, p99 (ms) | 76.2 (67.2–76.6) | 68.7 (65.2–85.2) | no clear difference |
| v65536-b16-r10 | Stale reads (%) | 1.6 (1.52–1.69) | 1.67 (1.5–1.9) | no clear difference |
| v65536-b16-r10 | Writes achieved, all writers (per s) | 160 (160–160) | 160 (160–160) | no clear difference |
| v65536-b16-r10 | Largest writer lag (ms) | 19.1 (17.9–22.5) | 20.1 (20.1–28.4) | no clear difference |
| v65536-b16-r10 | CPU while writing, median peer (cores) | 0.209 (0.187–0.226) | 0.198 (0.185–0.229) | no clear difference |
| v65536-b16-r10 | Sync traffic while writing (KB/s) | 12477 (12431–12513) | 12480 (12442–12489) | no clear difference |
| v65536-b16-r10 | Converged after the last write (s) | 0.00553 (0.00451–0.0078) | 0.00632 (0.00539–0.0084) | no clear difference |
| v64-b1-r100 | Delivery, same laptop, p50 (ms) | 0.895 (0.871–0.904) | 0.91 (0.903–0.91) | no clear difference |
| v64-b1-r100 | Delivery, same laptop, p99 (ms) | 1.76 (1.7–1.78) | 1.79 (1.78–1.8) | no clear difference |
| v64-b1-r100 | Stale reads (%) | 0.125 (0.0626–0.188) | 0.0833 (0.0417–0.125) | no clear difference |
| v64-b1-r100 | Writes achieved, all writers (per s) | 100 (100–100) | 100 (100–100) | no clear difference |
| v64-b1-r100 | Largest writer lag (ms) | 1.85 (1.4–6.12) | 3.93 (2.11–9.3) | no clear difference |
| v64-b1-r100 | CPU while writing, median peer (cores) | 0.13 (0.127–0.135) | 0.137 (0.129–0.139) | no clear difference |
| v64-b1-r100 | Sync traffic while writing (KB/s) | 21.8 (21.7–21.8) | 21.8 (21.6–21.8) | no clear difference |
| v64-b1-r100 | Converged after the last write (s) | 0.000763 (0.000699–0.00109) | 0.000875 (0.000843–0.000996) | no clear difference |
| v1024-b1-r100 | Delivery, same laptop, p50 (ms) | 0.906 (0.891–0.909) | 0.917 (0.91–0.936) | **grpc higher (1.01×)** |
| v1024-b1-r100 | Delivery, same laptop, p99 (ms) | 1.77 (1.76–1.77) | 1.85 (1.8–1.87) | **grpc higher (1.04×)** |
| v1024-b1-r100 | Stale reads (%) | 0.104 (0.0834–0.104) | 0.0625 (0.0417–0.104) | no clear difference |
| v1024-b1-r100 | Writes achieved, all writers (per s) | 100 (100–100) | 100 (100–100) | no clear difference |
| v1024-b1-r100 | Largest writer lag (ms) | 1.95 (1.37–5.26) | 5.01 (1.64–9.02) | no clear difference |
| v1024-b1-r100 | CPU while writing, median peer (cores) | 0.135 (0.125–0.142) | 0.13 (0.123–0.141) | no clear difference |
| v1024-b1-r100 | Sync traffic while writing (KB/s) | 211 (209–211) | 211 (209–211) | no clear difference |
| v1024-b1-r100 | Converged after the last write (s) | 0.000825 (0.000756–0.0015) | 0.000914 (0.000794–0.000967) | no clear difference |

### M4 on Conlyns-MacBook-Pro.local

baseline: f08fe59; grpc: 97144e8. Median (min–max) over the repeats.

| Cell | Metric | baseline | grpc | Verdict |
|---|---|---|---|---|
| v64-b1-r100 | Delivery, same laptop, p50 (ms) | 1.42 (1.36–1.49) | 1.49 (1.45–1.49) | no clear difference |
| v64-b1-r100 | Delivery, same laptop, p99 (ms) | 1.85 (1.73–1.86) | 3.66 (2.4–4.36) | **grpc higher (1.98×)** |
| v64-b1-r100 | Stale reads (%) | 0.0625 (0.0208–0.125) | 0.0625 (0.0208–0.312) | no clear difference |
| v64-b1-r100 | Writes achieved, all writers (per s) | 100 (100–100) | 100 (100–100) | no clear difference |
| v64-b1-r100 | Largest writer lag (ms) | 60.7 (6.68–61.6) | 32.6 (22.7–59.2) | no clear difference |
| v64-b1-r100 | CPU while writing, median peer (cores) | 0.171 (0.17–0.177) | 0.175 (0.168–0.176) | no clear difference |
| v64-b1-r100 | Sync traffic while writing (KB/s) | 21.9 (21.7–21.9) | 21.9 (21.7–21.9) | no clear difference |
| v64-b1-r100 | Converged after the last write (s) | 0.00148 (0.00143–0.00155) | 0.0015 (0.00112–0.00152) | no clear difference |
| v1024-b1-r100 | Delivery, same laptop, p50 (ms) | 1.11 (0.785–1.17) | 1.09 (0.631–1.3) | no clear difference |
| v1024-b1-r100 | Delivery, same laptop, p99 (ms) | 50.1 (3.18–50.8) | 7.14 (1.56–7.62) | no clear difference |
| v1024-b1-r100 | Stale reads (%) | 0.208 (0.0208–0.312) | 0.0625 (0.0625–0.125) | no clear difference |
| v1024-b1-r100 | Writes achieved, all writers (per s) | 100 (100–100) | 100 (100–100) | **grpc lower (1×)** |
| v1024-b1-r100 | Largest writer lag (ms) | 92.6 (29.9–116) | 37.6 (36.6–48) | no clear difference |
| v1024-b1-r100 | CPU while writing, median peer (cores) | 0.146 (0.116–0.147) | 0.157 (0.096–0.16) | no clear difference |
| v1024-b1-r100 | Sync traffic while writing (KB/s) | 211 (210–212) | 212 (210–212) | no clear difference |
| v1024-b1-r100 | Converged after the last write (s) | 0.000734 (0.000644–0.00102) | 0.00153 (0.000637–0.00157) | no clear difference |
| v8192-b1-r100 | Delivery, same laptop, p50 (ms) | 0.68 (0.658–1.36) | 0.993 (0.795–1.25) | no clear difference |
| v8192-b1-r100 | Delivery, same laptop, p99 (ms) | 3.44 (1.74–3.74) | 3.33 (2.43–5.33) | no clear difference |
| v8192-b1-r100 | Stale reads (%) | 0.0208 (0.0208–0.0417) | 0.208 (0.125–0.25) | **grpc higher (10×)** |
| v8192-b1-r100 | Writes achieved, all writers (per s) | 100 (100–100) | 100 (100–100) | no clear difference |
| v8192-b1-r100 | Largest writer lag (ms) | 7.58 (6.87–50.6) | 35.8 (33–62) | no clear difference |
| v8192-b1-r100 | CPU while writing, median peer (cores) | 0.11 (0.108–0.182) | 0.153 (0.142–0.176) | no clear difference |
| v8192-b1-r100 | Sync traffic while writing (KB/s) | 1626 (1615–1629) | 1625 (1613–1627) | no clear difference |
| v8192-b1-r100 | Converged after the last write (s) | 0.000632 (0.000529–0.00151) | 0.00101 (0.000675–0.00103) | no clear difference |
| v65536-b1-r100 | Delivery, same laptop, p50 (ms) | 1.15 (1.13–1.21) | 1.18 (1.17–1.18) | no clear difference |
| v65536-b1-r100 | Delivery, same laptop, p99 (ms) | 53.2 (48.3–56.7) | 48.7 (47.8–50.7) | no clear difference |
| v65536-b1-r100 | Stale reads (%) | 0.396 (0.271–0.458) | 0.333 (0.208–0.396) | no clear difference |
| v65536-b1-r100 | Writes achieved, all writers (per s) | 100 (100–100) | 100 (100–100) | no clear difference |
| v65536-b1-r100 | Largest writer lag (ms) | 36.9 (32.6–40.3) | 39.8 (32.9–57.9) | no clear difference |
| v65536-b1-r100 | CPU while writing, median peer (cores) | 0.256 (0.254–0.262) | 0.266 (0.261–0.267) | no clear difference |
| v65536-b1-r100 | Sync traffic while writing (KB/s) | 12251 (12183–12278) | 12254 (12186–12281) | no clear difference |
| v65536-b1-r100 | Converged after the last write (s) | 0.00107 (0.00096–0.0012) | 0.00121 (0.00109–0.00131) | no clear difference |
| v65536-b1-r1000 | Delivery, same laptop, p50 (ms) | 246 (133–299) | 246 (225–259) | no clear difference |
| v65536-b1-r1000 | Delivery, same laptop, p99 (ms) | 1306 (417–1552) | 547 (526–567) | no clear difference |
| v65536-b1-r1000 | Stale reads (%) | 70.9 (56.1–72.2) | 67.3 (66.8–68.3) | no clear difference |
| v65536-b1-r1000 | Writes achieved, all writers (per s) | 946 (925–989) | 930 (928–933) | no clear difference |
| v65536-b1-r1000 | Largest writer lag (ms) | 1137 (346–1570) | 1372 (1346–1500) | no clear difference |
| v65536-b1-r1000 | CPU while writing, median peer (cores) | 0.724 (0.711–0.731) | 0.721 (0.721–0.722) | no clear difference |
| v65536-b1-r1000 | Sync traffic while writing (KB/s) | 11056 (11050–11070) | 11063 (11061–11743) | no clear difference |
| v65536-b1-r1000 | Converged after the last write (s) | 0.172 (0.0635–0.324) | 0.255 (0.168–0.286) | no clear difference |
| v65536-b16-r10 | Delivery, same laptop, p50 (ms) | 10.7 (10.1–10.9) | 11.1 (11–11.3) | **grpc higher (1.03×)** |
| v65536-b16-r10 | Delivery, same laptop, p99 (ms) | 77.9 (69.4–85.8) | 74.7 (69.3–80.7) | no clear difference |
| v65536-b16-r10 | Stale reads (%) | 1.6 (1.52–1.65) | 1.58 (1.48–1.79) | no clear difference |
| v65536-b16-r10 | Writes achieved, all writers (per s) | 160 (160–160) | 160 (160–160) | **grpc lower (1×)** |
| v65536-b16-r10 | Largest writer lag (ms) | 73.1 (21.9–85) | 26 (24.1–50.7) | no clear difference |
| v65536-b16-r10 | CPU while writing, median peer (cores) | 0.228 (0.206–0.231) | 0.233 (0.227–0.235) | no clear difference |
| v65536-b16-r10 | Sync traffic while writing (KB/s) | 12442 (12417–12454) | 12511 (12485–12517) | **grpc higher (1.01×)** |
| v65536-b16-r10 | Converged after the last write (s) | 0.0082 (0.00767–0.00936) | 0.00853 (0.0064–0.00927) | no clear difference |

### M6a on Conlyns-MacBook-Pro.local

baseline: f08fe59; grpc: 97144e8. Median (min–max) over the repeats.

| Cell | Metric | baseline | grpc | Verdict |
|---|---|---|---|---|
| - | Delivery, same laptop, p50 (ms) | 7.75 (7.65–8.04) | 6.72 (6.08–6.84) | **grpc lower (1.15×)** |
| - | Delivery, same laptop, p99 (ms) | 872 (824–913) | 900 (887–920) | no clear difference |
| - | Delivery, other laptops, p50 (ms) | 7.42 (7.39–7.54) | 6.75 (6.2–6.92) | **grpc lower (1.1×)** |
| - | Delivery, other laptops, p99 (ms) | 873 (855–914) | 894 (877–1206) | no clear difference |
| - | Writes achieved, all writers (per s) | 50 (50–50) | 50 (50–50) | no clear difference |
| - | Largest writer lag (ms) | 16.2 (15.2–30.2) | 11.9 (8.25–42) | no clear difference |
| - | CPU while writing, median peer (cores) | 0.132 (0.128–0.134) | 0.12 (0.12–0.125) | **grpc lower (1.1×)** |
| - | Sync traffic while writing (KB/s) | 582 (578–583) | 585 (578–587) | no clear difference |
| - | Concurrent overwrites (%) | 0.149 (0.128–0.149) | 0.149 (0.106–0.149) | no clear difference |
| - | Converged after the last write (s) | 0.0125 (0.00888–0.0136) | 0.0109 (0.0105–0.0114) | no clear difference |
| - | Crash noticed by the slowest peer (s) | 6.09 (4.86–7.03) | 5.98 (5.93–5.98) | no clear difference |

