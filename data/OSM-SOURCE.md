# OpenStreetMap source and attribution

The local corridor geometries in `bandung_osm_routes.geojson` are derived from
OpenStreetMap road ways. The source extract was obtained from the Overpass API:

- Extract timestamp: `2026-11-27T06:39:52Z`
- Bounding box (south, west, north, east): `-6.96, 107.57, -6.87, 107.67`
- Query: primary, secondary, tertiary, and unclassified highway ways in that
  bounding box, with their geometry.
- Synthetic corridor lines: shortest paths through the extracted OSM road graph
  between project-selected endpoints; route IDs, directions, and stop locations
  are generated for this simulation.
- Attribution: © OpenStreetMap contributors
- License: Open Database License (ODbL) 1.0
- Copyright and license: https://www.openstreetmap.org/copyright

`R01`, `R02`, and `R03` are generic simulated corridors and are not represented
as official Trans Metro Bandung routes. The static GeoJSON is an OSM-derived
database; redistribution and derivative use must comply with the ODbL.
