### M1 on Conlyns-MacBook-Pro.local

grpc: 97144e8; shm: 97144e8. Median (min–max) over the repeats.

| Cell | Metric | grpc | shm | Verdict |
|---|---|---|---|---|
| - | Delivery, same laptop, p50 (ms) | 6.41 (6.07–6.65) | 0.612 (0.43–0.67) | **shm lower (10.5×)** |
| - | Delivery, same laptop, p99 (ms) | 37 (31.5–40) | 2.45 (1.76–2.57) | **shm lower (15.1×)** |
| - | Delivery, other laptops, p50 (ms) | 6.35 (6.21–6.35) | 6.82 (5.85–7.1) | no clear difference |
| - | Delivery, other laptops, p99 (ms) | 36.2 (30.4–37.8) | 30.6 (29.1–33) | no clear difference |
| - | Stale reads (%) | 0.0845 (0.0751–0.103) | 0.0752 (0.0474–0.0845) | no clear difference |
| - | Sender time per write (ms) | 12.1 (12–12.2) | 12.3 (11.2–13) | no clear difference |
| - | Writes achieved, all writers (per s) | 120 (120–120) | 120 (120–120) | no clear difference |
| - | Largest writer lag (ms) | 12 (10.9–14.2) | 19.7 (10.1–25.8) | no clear difference |
| - | CPU while writing, median peer (cores) | 0.228 (0.205–0.228) | 0.219 (0.196–0.222) | no clear difference |
| - | Sync traffic while writing (KB/s) | 768 (765–769) | 769 (765–777) | no clear difference |
| - | Concurrent overwrites (%) | 0.17 (0.0709–0.227) | 0.0576 (0.0568–0.142) | no clear difference |
| - | Converged after the last write (s) | 0.0142 (0.0117–0.0151) | 0.0139 (0.0138–0.0222) | no clear difference |

### M4 on Cameron-Laptop

grpc: 97144e8; shm: 97144e8. Median (min–max) over the repeats.

| Cell | Metric | grpc | shm | Verdict |
|---|---|---|---|---|
| v64-b1-r100 | Delivery, same laptop, p50 (ms) | 0.91 (0.903–0.91) | 0.38 (0.371–0.388) | **shm lower (2.39×)** |
| v64-b1-r100 | Delivery, same laptop, p99 (ms) | 1.79 (1.78–1.8) | 0.696 (0.694–0.698) | **shm lower (2.57×)** |
| v64-b1-r100 | Stale reads (%) | 0.0833 (0.0417–0.125) | 0.0417 (0.0417–0.0625) | no clear difference |
| v64-b1-r100 | Sender time per write (ms) | 1.44 (1.4–1.45) | 0.117 (0.108–0.12) | **shm lower (12.3×)** |
| v64-b1-r100 | Writes achieved, all writers (per s) | 100 (100–100) | 100 (100–100) | no clear difference |
| v64-b1-r100 | Largest writer lag (ms) | 3.93 (2.11–9.3) | 1.45 (1.37–1.5) | **shm lower (2.71×)** |
| v64-b1-r100 | CPU while writing, median peer (cores) | 0.137 (0.129–0.139) | 0.0588 (0.0557–0.0672) | **shm lower (2.32×)** |
| v64-b1-r100 | Sync traffic while writing (KB/s) | 21.8 (21.6–21.8) | 21.7 (21.6–21.8) | no clear difference |
| v64-b1-r100 | Converged after the last write (s) | 0.000875 (0.000843–0.000996) | 0.000347 (0.00031–0.000546) | **shm lower (2.52×)** |
| v1024-b1-r100 | Delivery, same laptop, p50 (ms) | 0.917 (0.91–0.936) | 0.392 (0.389–0.399) | **shm lower (2.34×)** |
| v1024-b1-r100 | Delivery, same laptop, p99 (ms) | 1.85 (1.8–1.87) | 0.745 (0.696–0.746) | **shm lower (2.48×)** |
| v1024-b1-r100 | Stale reads (%) | 0.0625 (0.0417–0.104) | 0.0834 (0.0417–0.125) | no clear difference |
| v1024-b1-r100 | Sender time per write (ms) | 1.46 (1.46–1.52) | 0.119 (0.118–0.127) | **shm lower (12.3×)** |
| v1024-b1-r100 | Writes achieved, all writers (per s) | 100 (100–100) | 100 (100–100) | **shm higher (1×)** |
| v1024-b1-r100 | Largest writer lag (ms) | 5.01 (1.64–9.02) | 9.27 (3.02–14.8) | no clear difference |
| v1024-b1-r100 | CPU while writing, median peer (cores) | 0.13 (0.123–0.141) | 0.0692 (0.0576–0.072) | **shm lower (1.88×)** |
| v1024-b1-r100 | Sync traffic while writing (KB/s) | 211 (209–211) | 211 (209–211) | no clear difference |
| v1024-b1-r100 | Converged after the last write (s) | 0.000914 (0.000794–0.000967) | 0.000408 (0.000341–0.000561) | **shm lower (2.24×)** |
| v8192-b1-r100 | Delivery, same laptop, p50 (ms) | 0.948 (0.947–0.952) | 0.413 (0.411–0.417) | **shm lower (2.3×)** |
| v8192-b1-r100 | Delivery, same laptop, p99 (ms) | 4.43 (3.83–4.49) | 0.96 (0.952–1.22) | **shm lower (4.62×)** |
| v8192-b1-r100 | Stale reads (%) | 0.0417 (0.0208–0.125) | 0.0833 (0.0417–0.104) | no clear difference |
| v8192-b1-r100 | Sender time per write (ms) | 1.58 (1.55–1.58) | 0.133 (0.124–0.135) | **shm lower (11.9×)** |
| v8192-b1-r100 | Writes achieved, all writers (per s) | 100 (100–100) | 100 (100–100) | no clear difference |
| v8192-b1-r100 | Largest writer lag (ms) | 7.72 (4.01–8.47) | 7.08 (6.11–9.79) | no clear difference |
| v8192-b1-r100 | CPU while writing, median peer (cores) | 0.144 (0.133–0.153) | 0.0746 (0.0721–0.0764) | **shm lower (1.94×)** |
| v8192-b1-r100 | Sync traffic while writing (KB/s) | 1621 (1608–1621) | 1616 (1607–1620) | no clear difference |
| v8192-b1-r100 | Converged after the last write (s) | 0.00108 (0.000739–0.00116) | 0.000466 (0.00031–0.000539) | **shm lower (2.32×)** |
| v65536-b1-r100 | Delivery, same laptop, p50 (ms) | 1.16 (1.15–1.17) | 0.641 (0.605–0.644) | **shm lower (1.8×)** |
| v65536-b1-r100 | Delivery, same laptop, p99 (ms) | 54.6 (54.1–59) | 18.6 (16.1–19.1) | **shm lower (2.93×)** |
| v65536-b1-r100 | Stale reads (%) | 0.354 (0.354–0.417) | 0.0834 (0.0834–0.104) | **shm lower (4.25×)** |
| v65536-b1-r100 | Sender time per write (ms) | 2.24 (2.18–2.27) | 0.211 (0.205–0.247) | **shm lower (10.6×)** |
| v65536-b1-r100 | Writes achieved, all writers (per s) | 100 (100–100) | 100 (100–100) | no clear difference |
| v65536-b1-r100 | Largest writer lag (ms) | 26 (25.4–27.6) | 22.7 (22.7–26) | no clear difference |
| v65536-b1-r100 | CPU while writing, median peer (cores) | 0.239 (0.238–0.247) | 0.164 (0.163–0.172) | **shm lower (1.46×)** |
| v65536-b1-r100 | Sync traffic while writing (KB/s) | 12216 (12133–12233) | 12198 (12122–12208) | no clear difference |
| v65536-b1-r100 | Converged after the last write (s) | 0.000987 (0.000855–0.00112) | 0.000623 (0.00048–0.000713) | **shm lower (1.58×)** |
| v65536-b1-r1000 | Delivery, same laptop, p50 (ms) | 1.3 (1.29–1.3) | 0.308 (0.307–0.308) | **shm lower (4.22×)** |
| v65536-b1-r1000 | Delivery, same laptop, p99 (ms) | 101 (98.6–113) | 26 (25.6–26.9) | **shm lower (3.88×)** |
| v65536-b1-r1000 | Stale reads (%) | 6.39 (5.83–7.58) | 1.42 (1.29–1.44) | **shm lower (4.51×)** |
| v65536-b1-r1000 | Sender time per write (ms) | 0.824 (0.823–0.827) | 0.0859 (0.0846–0.0889) | **shm lower (9.59×)** |
| v65536-b1-r1000 | Writes achieved, all writers (per s) | 1000 (1000–1000) | 1000 (1000–1000) | no clear difference |
| v65536-b1-r1000 | Largest writer lag (ms) | 54.3 (53.3–61.2) | 34.2 (32–36.8) | **shm lower (1.59×)** |
| v65536-b1-r1000 | CPU while writing, median peer (cores) | 0.916 (0.913–0.93) | 0.446 (0.44–0.455) | **shm lower (2.05×)** |
| v65536-b1-r1000 | Sync traffic while writing (KB/s) | 12428 (12425–12430) | 12430 (12423–12437) | no clear difference |
| v65536-b1-r1000 | Converged after the last write (s) | 0.00123 (0.000957–0.00132) | 0.00021 (0.000195–0.000259) | **shm lower (5.84×)** |
| v65536-b16-r10 | Delivery, same laptop, p50 (ms) | 10.3 (9.92–10.3) | 6.45 (6.26–6.79) | **shm lower (1.6×)** |
| v65536-b16-r10 | Delivery, same laptop, p99 (ms) | 68.7 (65.2–85.2) | 28.7 (27.3–31) | **shm lower (2.39×)** |
| v65536-b16-r10 | Stale reads (%) | 1.67 (1.5–1.9) | 0.75 (0.729–0.771) | **shm lower (2.22×)** |
| v65536-b16-r10 | Sender time per write (ms) | 0.865 (0.84–0.944) | 0.184 (0.17–0.193) | **shm lower (4.7×)** |
| v65536-b16-r10 | Writes achieved, all writers (per s) | 160 (160–160) | 160 (160–160) | no clear difference |
| v65536-b16-r10 | Largest writer lag (ms) | 20.1 (20.1–28.4) | 22.1 (18.4–26.4) | no clear difference |
| v65536-b16-r10 | CPU while writing, median peer (cores) | 0.198 (0.185–0.229) | 0.168 (0.161–0.178) | **shm lower (1.18×)** |
| v65536-b16-r10 | Sync traffic while writing (KB/s) | 12480 (12442–12489) | 12470 (12431–12509) | no clear difference |
| v65536-b16-r10 | Converged after the last write (s) | 0.00632 (0.00539–0.0084) | 0.00566 (0.00559–0.00601) | no clear difference |

### M4 on Conlyns-MacBook-Pro.local

grpc: 97144e8; shm: 97144e8. Median (min–max) over the repeats.

| Cell | Metric | grpc | shm | Verdict |
|---|---|---|---|---|
| v64-b1-r100 | Delivery, same laptop, p50 (ms) | 1.49 (1.45–1.49) | 0.578 (0.374–0.581) | **shm lower (2.57×)** |
| v64-b1-r100 | Delivery, same laptop, p99 (ms) | 3.66 (2.4–4.36) | 0.802 (0.797–0.805) | **shm lower (4.56×)** |
| v64-b1-r100 | Stale reads (%) | 0.0625 (0.0208–0.312) | 0.0208 (0–0.0833) | no clear difference |
| v64-b1-r100 | Sender time per write (ms) | 1.75 (1.75–1.78) | 0.127 (0.0995–0.129) | **shm lower (13.8×)** |
| v64-b1-r100 | Writes achieved, all writers (per s) | 100 (100–100) | 100 (100–100) | no clear difference |
| v64-b1-r100 | Largest writer lag (ms) | 32.6 (22.7–59.2) | 8.35 (2.52–8.37) | **shm lower (3.9×)** |
| v64-b1-r100 | CPU while writing, median peer (cores) | 0.175 (0.168–0.176) | 0.0912 (0.0696–0.0915) | **shm lower (1.92×)** |
| v64-b1-r100 | Sync traffic while writing (KB/s) | 21.9 (21.7–21.9) | 21.9 (21.7–21.9) | no clear difference |
| v64-b1-r100 | Converged after the last write (s) | 0.0015 (0.00112–0.00152) | 0.000345 (0.00024–0.000579) | **shm lower (4.34×)** |
| v1024-b1-r100 | Delivery, same laptop, p50 (ms) | 1.09 (0.631–1.3) | 0.347 (0.294–0.595) | **shm lower (3.15×)** |
| v1024-b1-r100 | Delivery, same laptop, p99 (ms) | 7.14 (1.56–7.62) | 0.884 (0.769–1.07) | **shm lower (8.07×)** |
| v1024-b1-r100 | Stale reads (%) | 0.0625 (0.0625–0.125) | 0 (0–0.0417) | **shm lower** |
| v1024-b1-r100 | Sender time per write (ms) | 1.57 (0.978–1.65) | 0.107 (0.0973–0.139) | **shm lower (14.7×)** |
| v1024-b1-r100 | Writes achieved, all writers (per s) | 100 (100–100) | 100 (100–100) | no clear difference |
| v1024-b1-r100 | Largest writer lag (ms) | 37.6 (36.6–48) | 7.22 (6.78–27.1) | **shm lower (5.21×)** |
| v1024-b1-r100 | CPU while writing, median peer (cores) | 0.157 (0.096–0.16) | 0.0706 (0.0675–0.0946) | **shm lower (2.23×)** |
| v1024-b1-r100 | Sync traffic while writing (KB/s) | 212 (210–212) | 212 (210–212) | no clear difference |
| v1024-b1-r100 | Converged after the last write (s) | 0.00153 (0.000637–0.00157) | 0.00062 (0.000315–0.000757) | no clear difference |
| v8192-b1-r100 | Delivery, same laptop, p50 (ms) | 0.993 (0.795–1.25) | 0.508 (0.446–0.574) | **shm lower (1.95×)** |
| v8192-b1-r100 | Delivery, same laptop, p99 (ms) | 3.33 (2.43–5.33) | 1.2 (1.04–1.3) | **shm lower (2.77×)** |
| v8192-b1-r100 | Stale reads (%) | 0.208 (0.125–0.25) | 0.0833 (0.0208–0.104) | **shm lower (2.5×)** |
| v8192-b1-r100 | Sender time per write (ms) | 1.46 (1.35–1.66) | 0.13 (0.129–0.14) | **shm lower (11.2×)** |
| v8192-b1-r100 | Writes achieved, all writers (per s) | 100 (100–100) | 100 (100–100) | no clear difference |
| v8192-b1-r100 | Largest writer lag (ms) | 35.8 (33–62) | 10.6 (8.07–36) | no clear difference |
| v8192-b1-r100 | CPU while writing, median peer (cores) | 0.153 (0.142–0.176) | 0.0895 (0.0869–0.0974) | **shm lower (1.71×)** |
| v8192-b1-r100 | Sync traffic while writing (KB/s) | 1625 (1613–1627) | 1625 (1615–1628) | no clear difference |
| v8192-b1-r100 | Converged after the last write (s) | 0.00101 (0.000675–0.00103) | 0.000327 (0.000303–0.000613) | **shm lower (3.1×)** |
| v65536-b1-r100 | Delivery, same laptop, p50 (ms) | 1.18 (1.17–1.18) | 0.596 (0.595–0.597) | **shm lower (1.97×)** |
| v65536-b1-r100 | Delivery, same laptop, p99 (ms) | 48.7 (47.8–50.7) | 24.3 (23.1–24.8) | **shm lower (2.01×)** |
| v65536-b1-r100 | Stale reads (%) | 0.333 (0.208–0.396) | 0.104 (0.0833–0.167) | **shm lower (3.2×)** |
| v65536-b1-r100 | Sender time per write (ms) | 2.35 (2.32–2.37) | 0.414 (0.364–0.43) | **shm lower (5.67×)** |
| v65536-b1-r100 | Writes achieved, all writers (per s) | 100 (100–100) | 100 (100–100) | no clear difference |
| v65536-b1-r100 | Largest writer lag (ms) | 39.8 (32.9–57.9) | 35.5 (34.6–61.1) | no clear difference |
| v65536-b1-r100 | CPU while writing, median peer (cores) | 0.266 (0.261–0.267) | 0.209 (0.209–0.213) | **shm lower (1.27×)** |
| v65536-b1-r100 | Sync traffic while writing (KB/s) | 12254 (12186–12281) | 12255 (12186–12286) | no clear difference |
| v65536-b1-r100 | Converged after the last write (s) | 0.00121 (0.00109–0.00131) | 0.000586 (0.00034–0.00068) | **shm lower (2.07×)** |
| v65536-b1-r1000 | Delivery, same laptop, p50 (ms) | 246 (225–259) | 0.412 (0.348–0.419) | **shm lower (598×)** |
| v65536-b1-r1000 | Delivery, same laptop, p99 (ms) | 547 (526–567) | 105 (101–157) | **shm lower (5.21×)** |
| v65536-b1-r1000 | Stale reads (%) | 67.3 (66.8–68.3) | 10.5 (9.69–13.6) | **shm lower (6.44×)** |
| v65536-b1-r1000 | Sender time per write (ms) | 0.511 (0.503–0.514) | 0.137 (0.126–0.149) | **shm lower (3.72×)** |
| v65536-b1-r1000 | Writes achieved, all writers (per s) | 930 (928–933) | 997 (993–999) | **shm higher (1.07×)** |
| v65536-b1-r1000 | Largest writer lag (ms) | 1372 (1346–1500) | 217 (92.1–260) | **shm lower (6.32×)** |
| v65536-b1-r1000 | CPU while writing, median peer (cores) | 0.721 (0.721–0.722) | 0.604 (0.604–0.605) | **shm lower (1.19×)** |
| v65536-b1-r1000 | Sync traffic while writing (KB/s) | 11063 (11061–11743) | 12431 (11764–12438) | **shm higher (1.12×)** |
| v65536-b1-r1000 | Converged after the last write (s) | 0.255 (0.168–0.286) | 0.0168 (0.0149–0.0505) | **shm lower (15.2×)** |
| v65536-b16-r10 | Delivery, same laptop, p50 (ms) | 11.1 (11–11.3) | 8.67 (6.09–9.09) | **shm lower (1.28×)** |
| v65536-b16-r10 | Delivery, same laptop, p99 (ms) | 74.7 (69.3–80.7) | 53.3 (47.9–53.4) | **shm lower (1.4×)** |
| v65536-b16-r10 | Stale reads (%) | 1.58 (1.48–1.79) | 0.896 (0.625–1.12) | **shm lower (1.77×)** |
| v65536-b16-r10 | Sender time per write (ms) | 0.963 (0.955–0.971) | 0.338 (0.284–0.346) | **shm lower (2.85×)** |
| v65536-b16-r10 | Writes achieved, all writers (per s) | 160 (160–160) | 160 (160–160) | no clear difference |
| v65536-b16-r10 | Largest writer lag (ms) | 26 (24.1–50.7) | 35.5 (29.4–41.6) | no clear difference |
| v65536-b16-r10 | CPU while writing, median peer (cores) | 0.233 (0.227–0.235) | 0.208 (0.207–0.211) | **shm lower (1.12×)** |
| v65536-b16-r10 | Sync traffic while writing (KB/s) | 12511 (12485–12517) | 12445 (12430–12458) | **shm lower (1.01×)** |
| v65536-b16-r10 | Converged after the last write (s) | 0.00853 (0.0064–0.00927) | 0.00593 (0.0026–0.00594) | **shm lower (1.44×)** |

### M6a on Conlyns-MacBook-Pro.local

grpc: 97144e8; shm: 97144e8. Median (min–max) over the repeats.

| Cell | Metric | grpc | shm | Verdict |
|---|---|---|---|---|
| - | Delivery, same laptop, p50 (ms) | 6.72 (6.08–6.84) | 0.693 (0.655–0.707) | **shm lower (9.7×)** |
| - | Delivery, same laptop, p99 (ms) | 900 (887–920) | 912 (865–915) | no clear difference |
| - | Delivery, other laptops, p50 (ms) | 6.75 (6.2–6.92) | 6.76 (6.62–6.85) | no clear difference |
| - | Delivery, other laptops, p99 (ms) | 894 (877–1206) | 901 (873–1126) | no clear difference |
| - | Sender time per write (ms) | 17 (16–17.2) | 15.7 (15.7–17.1) | no clear difference |
| - | Writes achieved, all writers (per s) | 50 (50–50) | 50 (50–50) | no clear difference |
| - | Largest writer lag (ms) | 11.9 (8.25–42) | 46 (40.7–51) | no clear difference |
| - | CPU while writing, median peer (cores) | 0.12 (0.12–0.125) | 0.111 (0.105–0.118) | **shm lower (1.08×)** |
| - | Sync traffic while writing (KB/s) | 585 (578–587) | 587 (586–592) | no clear difference |
| - | Concurrent overwrites (%) | 0.149 (0.106–0.149) | 0.128 (0.128–0.17) | no clear difference |
| - | Converged after the last write (s) | 0.0109 (0.0105–0.0114) | 0.0284 (0.0131–0.0336) | **shm higher (2.61×)** |
| - | Crash noticed by the slowest peer (s) | 5.98 (5.93–5.98) | 6.43 (5.71–7.94) | no clear difference |

### M7 on Cameron-Laptop

grpc: 97144e8; shm: 97144e8. Median (min–max) over the repeats.

| Cell | Metric | grpc | shm | Verdict |
|---|---|---|---|---|
| p2-v64 | Delivery, same laptop, p50 (ms) | 0.939 (0.922–0.979) | 0.381 (0.381–0.382) | **shm lower (2.46×)** |
| p2-v64 | Delivery, same laptop, p99 (ms) | 1.84 (1.79–2.51) | 0.72 (0.698–0.736) | **shm lower (2.56×)** |
| p2-v64 | Stale reads (%) | 0 (0–0.0421) | 0 (0–0.0422) | no clear difference |
| p2-v64 | Sender time per write (ms) | 1.49 (1.48–1.63) | 0.118 (0.11–0.121) | **shm lower (12.6×)** |
| p2-v64 | Writes achieved, all writers (per s) | 100 (100–100) | 100 (100–100) | no clear difference |
| p2-v64 | Largest writer lag (ms) | 4.73 (3.82–5.12) | 8.34 (6.52–11.2) | **shm higher (1.76×)** |
| p2-v64 | CPU while writing, median peer (cores) | 0.137 (0.135–0.146) | 0.0563 (0.0554–0.06) | **shm lower (2.43×)** |
| p2-v64 | Sync traffic while writing (KB/s) | 21.8 (21.8–21.9) | 21.9 (21.8–21.9) | no clear difference |
| p2-v64 | Concurrent overwrites (%) | 0 (0–0.16) | 0 (0–0) | no clear difference |
| p2-v64 | Converged after the last write (s) | 0.000982 (0.000768–0.00128) | 0.000369 (0.000341–0.000409) | **shm lower (2.66×)** |
| p4-v64 | Delivery, same laptop, p50 (ms) | 1.94 (1.7–2.09) | 0.446 (0.439–0.452) | **shm lower (4.36×)** |
| p4-v64 | Delivery, same laptop, p99 (ms) | 4.57 (3.94–4.92) | 1.04 (0.909–1.07) | **shm lower (4.39×)** |
| p4-v64 | Stale reads (%) | 0.193 (0.15–0.194) | 0.0217 (0–0.0433) | **shm lower (8.91×)** |
| p4-v64 | Sender time per write (ms) | 3.38 (2.92–3.57) | 0.195 (0.178–0.201) | **shm lower (17.4×)** |
| p4-v64 | Writes achieved, all writers (per s) | 200 (200–200) | 200 (200–200) | **shm lower (1×)** |
| p4-v64 | Largest writer lag (ms) | 4.09 (2.63–5.76) | 1.43 (1.39–1.51) | **shm lower (2.85×)** |
| p4-v64 | CPU while writing, median peer (cores) | 0.232 (0.22–0.246) | 0.0836 (0.0829–0.0843) | **shm lower (2.78×)** |
| p4-v64 | Sync traffic while writing (KB/s) | 44.4 (44.3–44.4) | 43.2 (43.2–43.3) | **shm lower (1.03×)** |
| p4-v64 | Concurrent overwrites (%) | 0.328 (0.0548–0.329) | 0.221 (0–0.332) | no clear difference |
| p4-v64 | Converged after the last write (s) | 0.00398 (0.00318–0.00631) | 0.000654 (0.000572–0.000698) | **shm lower (6.08×)** |
| p6-v64 | Delivery, same laptop, p50 (ms) | 2.78 (2.67–3.06) | 0.464 (0.463–0.479) | **shm lower (5.99×)** |
| p6-v64 | Delivery, same laptop, p99 (ms) | 6.59 (6.33–7.66) | 1.22 (1.19–1.23) | **shm lower (5.4×)** |
| p6-v64 | Stale reads (%) | 0.48 (0.436–0.569) | 0.0308 (0.0308–0.0308) | **shm lower (15.6×)** |
| p6-v64 | Sender time per write (ms) | 4.79 (4.64–5.42) | 0.235 (0.227–0.257) | **shm lower (20.3×)** |
| p6-v64 | Writes achieved, all writers (per s) | 300 (300–300) | 300 (300–300) | **shm lower (1×)** |
| p6-v64 | Largest writer lag (ms) | 2.04 (1.96–3.92) | 1.62 (1.58–5.52) | no clear difference |
| p6-v64 | CPU while writing, median peer (cores) | 0.361 (0.346–0.374) | 0.101 (0.0937–0.113) | **shm lower (3.58×)** |
| p6-v64 | Sync traffic while writing (KB/s) | 66.1 (65.2–66.3) | 65.8 (65.8–65.9) | no clear difference |
| p6-v64 | Concurrent overwrites (%) | 0.93 (0.522–1.38) | 0.14 (0.1–0.26) | **shm lower (6.64×)** |
| p6-v64 | Converged after the last write (s) | 0.0069 (0.0059–0.0101) | 0.000705 (0.00053–0.000859) | **shm lower (9.79×)** |
| p2-v65536 | Delivery, same laptop, p50 (ms) | 1.22 (1.2–1.23) | 0.664 (0.66–0.664) | **shm lower (1.83×)** |
| p2-v65536 | Delivery, same laptop, p99 (ms) | 49.3 (47.7–51.3) | 18.4 (17.9–18.6) | **shm lower (2.68×)** |
| p2-v65536 | Stale reads (%) | 0.0842 (0–0.126) | 0.0422 (0–0.0845) | no clear difference |
| p2-v65536 | Sender time per write (ms) | 2.89 (2.84–2.93) | 0.263 (0.243–0.265) | **shm lower (11×)** |
| p2-v65536 | Writes achieved, all writers (per s) | 100 (100–100) | 100 (100–100) | no clear difference |
| p2-v65536 | Largest writer lag (ms) | 28.2 (24.7–29.6) | 29.7 (27.2–30.3) | no clear difference |
| p2-v65536 | CPU while writing, median peer (cores) | 0.243 (0.24–0.247) | 0.172 (0.161–0.175) | **shm lower (1.41×)** |
| p2-v65536 | Sync traffic while writing (KB/s) | 12242 (12239–12250) | 12246 (12243–12252) | no clear difference |
| p2-v65536 | Concurrent overwrites (%) | 0.0534 (0–0.0534) | 0 (0–0.161) | no clear difference |
| p2-v65536 | Converged after the last write (s) | 0.00126 (0.00104–0.00152) | 0.000489 (0.000481–0.000581) | **shm lower (2.57×)** |
| p4-v65536 | Delivery, same laptop, p50 (ms) | 2.49 (2.39–2.84) | 0.693 (0.671–0.706) | **shm lower (3.6×)** |
| p4-v65536 | Delivery, same laptop, p99 (ms) | 66.1 (63.7–67.3) | 19.8 (18.9–21) | **shm lower (3.34×)** |
| p4-v65536 | Stale reads (%) | 0.926 (0.69–0.991) | 0.112 (0.0218–0.152) | **shm lower (8.26×)** |
| p4-v65536 | Sender time per write (ms) | 6.3 (6.28–6.6) | 0.359 (0.358–0.383) | **shm lower (17.5×)** |
| p4-v65536 | Writes achieved, all writers (per s) | 200 (200–200) | 200 (200–200) | no clear difference |
| p4-v65536 | Largest writer lag (ms) | 29.5 (28.4–30.8) | 30.4 (26.9–30.9) | no clear difference |
| p4-v65536 | CPU while writing, median peer (cores) | 0.404 (0.379–0.404) | 0.192 (0.179–0.194) | **shm lower (2.1×)** |
| p4-v65536 | Sync traffic while writing (KB/s) | 24864 (24829–24877) | 24195 (24194–24366) | **shm lower (1.03×)** |
| p4-v65536 | Concurrent overwrites (%) | 0.935 (0.797–1.68) | 0.195 (0.0578–0.39) | **shm lower (4.8×)** |
| p4-v65536 | Converged after the last write (s) | 0.00532 (0.0039–0.00702) | 0.000677 (0.000638–0.000764) | **shm lower (7.86×)** |
| p6-v65536 | Delivery, same laptop, p50 (ms) | 4.49 (4.49–4.74) | 0.691 (0.69–0.725) | **shm lower (6.5×)** |
| p6-v65536 | Delivery, same laptop, p99 (ms) | 98 (96.6–104) | 20.4 (19.3–21.6) | **shm lower (4.8×)** |
| p6-v65536 | Stale reads (%) | 2.63 (2.31–2.67) | 0.169 (0.0599–0.182) | **shm lower (15.5×)** |
| p6-v65536 | Sender time per write (ms) | 9.86 (9.63–9.9) | 0.436 (0.408–0.504) | **shm lower (22.6×)** |
| p6-v65536 | Writes achieved, all writers (per s) | 300 (300–300) | 300 (300–300) | no clear difference |
| p6-v65536 | Largest writer lag (ms) | 32.1 (29.2–41.2) | 31.5 (30–32.7) | no clear difference |
| p6-v65536 | CPU while writing, median peer (cores) | 0.551 (0.545–0.561) | 0.202 (0.201–0.218) | **shm lower (2.73×)** |
| p6-v65536 | Sync traffic while writing (KB/s) | 36935 (36658–37532) | 35956 (35822–36515) | **shm lower (1.03×)** |
| p6-v65536 | Concurrent overwrites (%) | 3.13 (2.86–3.2) | 0.373 (0.341–0.405) | **shm lower (8.39×)** |
| p6-v65536 | Converged after the last write (s) | 0.00785 (0.00688–0.00794) | 0.00134 (0.00134–0.0132) | no clear difference |

### M7 on Conlyns-MacBook-Pro.local

grpc: 97144e8; shm: 97144e8. Median (min–max) over the repeats.

| Cell | Metric | grpc | shm | Verdict |
|---|---|---|---|---|
| p2-v64 | Delivery, same laptop, p50 (ms) | 1.43 (1.37–1.45) | 0.581 (0.575–0.583) | **shm lower (2.46×)** |
| p2-v64 | Delivery, same laptop, p99 (ms) | 1.71 (1.67–2.01) | 1.2 (0.87–1.25) | **shm lower (1.42×)** |
| p2-v64 | Stale reads (%) | 0 (0–0) | 0.0419 (0–0.0838) | no clear difference |
| p2-v64 | Sender time per write (ms) | 1.73 (1.68–1.75) | 0.15 (0.144–0.154) | **shm lower (11.5×)** |
| p2-v64 | Writes achieved, all writers (per s) | 100 (100–100) | 100 (100–100) | no clear difference |
| p2-v64 | Largest writer lag (ms) | 6.36 (5.07–7.62) | 56.4 (31.7–64.2) | **shm higher (8.88×)** |
| p2-v64 | CPU while writing, median peer (cores) | 0.165 (0.16–0.168) | 0.0784 (0.0784–0.0789) | **shm lower (2.1×)** |
| p2-v64 | Sync traffic while writing (KB/s) | 21.9 (21.8–21.9) | 21.8 (21.8–21.9) | no clear difference |
| p2-v64 | Concurrent overwrites (%) | 0 (0–0.053) | 0.212 (0–0.265) | no clear difference |
| p2-v64 | Converged after the last write (s) | 0.00146 (0.0013–0.00147) | 0.000576 (0.000547–0.00115) | **shm lower (2.54×)** |
| p4-v64 | Delivery, same laptop, p50 (ms) | 2.07 (2.03–2.24) | 0.616 (0.49–0.71) | **shm lower (3.36×)** |
| p4-v64 | Delivery, same laptop, p99 (ms) | 6.24 (6.01–7.08) | 1.29 (1.25–2.24) | **shm lower (4.83×)** |
| p4-v64 | Stale reads (%) | 0.275 (0.275–0.593) | 0.149 (0.128–0.212) | **shm lower (1.84×)** |
| p4-v64 | Sender time per write (ms) | 3.51 (3.42–3.86) | 0.258 (0.221–0.331) | **shm lower (13.6×)** |
| p4-v64 | Writes achieved, all writers (per s) | 200 (200–200) | 200 (200–200) | no clear difference |
| p4-v64 | Largest writer lag (ms) | 13.2 (5.01–66.7) | 52.1 (22.8–67.7) | no clear difference |
| p4-v64 | CPU while writing, median peer (cores) | 0.275 (0.264–0.288) | 0.107 (0.0951–0.115) | **shm lower (2.57×)** |
| p4-v64 | Sync traffic while writing (KB/s) | 45.5 (45.4–45.5) | 45.4 (44.4–45.5) | no clear difference |
| p4-v64 | Concurrent overwrites (%) | 0.457 (0.43–0.564) | 0.353 (0.243–0.592) | no clear difference |
| p4-v64 | Converged after the last write (s) | 0.00353 (0.00265–0.00567) | 0.000528 (0.000507–0.000783) | **shm lower (6.68×)** |
| p6-v64 | Delivery, same laptop, p50 (ms) | 3.44 (2.91–3.65) | 0.691 (0.659–0.714) | **shm lower (4.97×)** |
| p6-v64 | Delivery, same laptop, p99 (ms) | 12.9 (9.03–24.2) | 1.85 (1.73–1.96) | **shm lower (6.94×)** |
| p6-v64 | Stale reads (%) | 0.706 (0.576–0.801) | 0.238 (0.221–0.277) | **shm lower (2.97×)** |
| p6-v64 | Sender time per write (ms) | 5.87 (5.02–6.45) | 0.413 (0.405–0.431) | **shm lower (14.2×)** |
| p6-v64 | Writes achieved, all writers (per s) | 300 (300–300) | 300 (300–300) | no clear difference |
| p6-v64 | Largest writer lag (ms) | 14.4 (9.98–17.7) | 14.1 (9.88–33.5) | no clear difference |
| p6-v64 | CPU while writing, median peer (cores) | 0.389 (0.361–0.404) | 0.136 (0.131–0.139) | **shm lower (2.85×)** |
| p6-v64 | Sync traffic while writing (KB/s) | 66.1 (65.9–66.1) | 65.7 (65.4–66.2) | no clear difference |
| p6-v64 | Concurrent overwrites (%) | 1.14 (1.14–1.64) | 0.711 (0.664–0.805) | **shm lower (1.61×)** |
| p6-v64 | Converged after the last write (s) | 0.00805 (0.00573–0.00957) | 0.000869 (0.000489–0.00114) | **shm lower (9.26×)** |
| p2-v65536 | Delivery, same laptop, p50 (ms) | 1.24 (1.21–1.25) | 0.668 (0.658–0.676) | **shm lower (1.85×)** |
| p2-v65536 | Delivery, same laptop, p99 (ms) | 47.8 (46.3–51.7) | 25.1 (24.2–25.3) | **shm lower (1.91×)** |
| p2-v65536 | Stale reads (%) | 0.168 (0.168–0.377) | 0.0838 (0.0419–0.126) | **shm lower (2×)** |
| p2-v65536 | Sender time per write (ms) | 3.26 (3.2–3.28) | 0.419 (0.348–0.424) | **shm lower (7.78×)** |
| p2-v65536 | Writes achieved, all writers (per s) | 100 (100–100) | 100 (100–100) | no clear difference |
| p2-v65536 | Largest writer lag (ms) | 33.2 (32.9–41) | 42 (34.5–84) | no clear difference |
| p2-v65536 | CPU while writing, median peer (cores) | 0.245 (0.244–0.248) | 0.185 (0.184–0.185) | **shm lower (1.32×)** |
| p2-v65536 | Sync traffic while writing (KB/s) | 12254 (12237–12267) | 12248 (12239–12267) | no clear difference |
| p2-v65536 | Concurrent overwrites (%) | 0.371 (0.212–0.53) | 0.0531 (0–0.0531) | **shm lower (7×)** |
| p2-v65536 | Converged after the last write (s) | 0.00132 (0.00122–0.0015) | 0.000702 (0.000523–0.000881) | **shm lower (1.88×)** |
| p4-v65536 | Delivery, same laptop, p50 (ms) | 2.88 (2.81–2.91) | 0.777 (0.757–0.777) | **shm lower (3.71×)** |
| p4-v65536 | Delivery, same laptop, p99 (ms) | 108 (104–112) | 34.1 (33.6–34.5) | **shm lower (3.17×)** |
| p4-v65536 | Stale reads (%) | 1.89 (1.44–1.99) | 0.446 (0.318–0.574) | **shm lower (4.23×)** |
| p4-v65536 | Sender time per write (ms) | 7.75 (7.7–7.78) | 0.748 (0.739–0.762) | **shm lower (10.4×)** |
| p4-v65536 | Writes achieved, all writers (per s) | 200 (200–200) | 200 (200–200) | **shm lower (1×)** |
| p4-v65536 | Largest writer lag (ms) | 65.7 (39.1–113) | 51.4 (43.1–53.2) | no clear difference |
| p4-v65536 | CPU while writing, median peer (cores) | 0.336 (0.331–0.344) | 0.213 (0.207–0.215) | **shm lower (1.58×)** |
| p4-v65536 | Sync traffic while writing (KB/s) | 24834 (24795–24843) | 24832 (24790–24848) | no clear difference |
| p4-v65536 | Concurrent overwrites (%) | 2.08 (2–2.27) | 0.486 (0.432–0.567) | **shm lower (4.27×)** |
| p4-v65536 | Converged after the last write (s) | 0.00373 (0.0029–0.00397) | 0.000981 (0.000798–0.00103) | **shm lower (3.8×)** |
| p6-v65536 | Delivery, same laptop, p50 (ms) | 6.42 (6.2–10.3) | 0.844 (0.766–0.868) | **shm lower (7.6×)** |
| p6-v65536 | Delivery, same laptop, p99 (ms) | 130 (127–144) | 37 (33.3–37.2) | **shm lower (3.51×)** |
| p6-v65536 | Stale reads (%) | 5.26 (4.48–5.75) | 0.619 (0.56–0.864) | **shm lower (8.51×)** |
| p6-v65536 | Sender time per write (ms) | 12 (12–13) | 1.06 (0.911–1.1) | **shm lower (11.3×)** |
| p6-v65536 | Writes achieved, all writers (per s) | 300 (300–300) | 300 (300–300) | no clear difference |
| p6-v65536 | Largest writer lag (ms) | 54.6 (50.1–58.3) | 49.7 (44.5–50.1) | **shm lower (1.1×)** |
| p6-v65536 | CPU while writing, median peer (cores) | 0.423 (0.415–0.43) | 0.23 (0.227–0.235) | **shm lower (1.84×)** |
| p6-v65536 | Sync traffic while writing (KB/s) | 35949 (35884–36539) | 36605 (36001–36665) | no clear difference |
| p6-v65536 | Concurrent overwrites (%) | 6.47 (6.22–7.32) | 1.18 (0.715–1.31) | **shm lower (5.5×)** |
| p6-v65536 | Converged after the last write (s) | 0.00809 (0.0063–0.0386) | 0.0163 (0.00107–0.0356) | no clear difference |

