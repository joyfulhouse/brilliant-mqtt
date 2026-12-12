# A portrait dashboard for one room

[Room dashboard YAML](room-dashboard.yaml) uses built-in Home Assistant
cards. The example uses two dimmable lights, two switches and three scenes.
It works independently of the [optional kiosk](../design/kiosk_lifecycle.md).
Loading this dashboard in HA leaves the panel's stock UI in place.
For an offline touch and display check, see the [renderer preview](../design/room-renderer.md).

![Office example with two dimmers, fan, speakers and scenes](room-dashboard.png)

## Adapt the view

1. Create a new blank dashboard in Home Assistant. Start with an unused
   dashboard so the raw configuration editor preserves your other views.
2. Open the new dashboard's raw configuration editor. Use the example as
   the full dashboard configuration. Replace the example entity IDs before
   saving. Each scene appears in the tile and both action targets. Check
   the scene contents, especially **All off**, before using it.
3. For another room, duplicate the view inside `views`. Give it a unique
   `path`, change the title and heading, and map its entities to that room.
   For a dashboard with URL path `room-panel`, the first view lives at
   `/room-panel/office`.
4. Preview the view at 360 by 640 CSS pixels. Check labels, sliders and
   access to the bottom row with your theme and dashboard header. Remove
   the scene row if you need more space. Use a switch tile for a binary
   load without brightness support.

The screenshot shows an isolated card preview with simulated states,
a dark theme and no navigation bar. The Home Assistant frontend
20260527.5 rendered the stack at 2x scale for a 720 by 1280 display.
Browser touch simulation exercised the light, switch and scene actions.
Physical display, gesture and stock restoration tests are separate.
