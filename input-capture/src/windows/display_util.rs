use windows::Win32::Foundation::RECT;

use crate::Position;

fn is_within_dp_region(point: (i32, i32), display: &RECT) -> bool {
    [
        Position::Left,
        Position::Right,
        Position::Top,
        Position::Bottom,
    ]
    .iter()
    .all(|&pos| is_within_dp_boundary(point, display, pos))
}

fn is_within_dp_boundary(point: (i32, i32), display: &RECT, pos: Position) -> bool {
    let (x, y) = point;
    match pos {
        Position::Left => display.left <= x,
        Position::Right => display.right > x,
        Position::Top => display.top <= y,
        Position::Bottom => display.bottom > y,
    }
}

/// returns whether the given position is within the display bounds with respect to the given
/// barrier position
///
/// # Arguments
///
/// * `x`:
/// * `y`:
/// * `displays`:
/// * `pos`:
///
/// returns: bool
///
fn in_bounds(point: (i32, i32), displays: &[RECT], pos: Position) -> bool {
    displays
        .iter()
        .any(|d| is_within_dp_boundary(point, d, pos))
}

fn in_display_region(point: (i32, i32), displays: &[RECT]) -> bool {
    displays.iter().any(|d| is_within_dp_region(point, d))
}

fn moved_across_boundary(
    prev_pos: (i32, i32),
    curr_pos: (i32, i32),
    displays: &[RECT],
    pos: Position,
) -> bool {
    /* was within bounds, but is not anymore */
    in_display_region(prev_pos, displays) && !in_bounds(curr_pos, displays, pos)
}

pub(crate) fn entered_barrier(
    prev_pos: (i32, i32),
    curr_pos: (i32, i32),
    displays: &[RECT],
) -> Option<Position> {
    [
        Position::Left,
        Position::Right,
        Position::Top,
        Position::Bottom,
    ]
    .into_iter()
    .find(|&pos| moved_across_boundary(prev_pos, curr_pos, displays, pos))
}

/// Distance to the display corners (in physical pixels) in which the cursor does
/// not leave the device, so corners and the buttons next to them stay usable.
const CORNER_SIZE: i32 = 150;

/// returns whether leaving a display towards `pos` at `point` happens next to
/// one of its corners. `point` is the last position within a display.
pub(crate) fn is_near_corner(point: (i32, i32), displays: &[RECT], pos: Position) -> bool {
    let Some(d) = displays.iter().find(|d| is_within_dp_region(point, d)) else {
        return false;
    };
    let (value, min, max) = match pos {
        Position::Left | Position::Right => (point.1, d.top, d.bottom),
        Position::Top | Position::Bottom => (point.0, d.left, d.right),
    };
    value < min + CORNER_SIZE || value >= max - CORNER_SIZE
}

///
/// clamp point to display bounds
///
/// # Arguments
///
/// * `prev_point`: coordinates, the cursor was before entering, within bounds of a display
/// * `entry_point`: point to clamp
///
/// returns: (i32, i32), the corrected entry point
///
pub(crate) fn clamp_to_display_bounds(
    display_regions: &[RECT],
    prev_point: (i32, i32),
    point: (i32, i32),
) -> (i32, i32) {
    /* find display where movement came from */
    let display = display_regions
        .iter()
        .find(|&d| is_within_dp_region(prev_point, d))
        .unwrap();

    /* clamp to bounds (inclusive) */
    let (x, y) = point;
    let (min_x, max_x) = (display.left, display.right - 1);
    let (min_y, max_y) = (display.top, display.bottom - 1);
    (x.clamp(min_x, max_x), y.clamp(min_y, max_y))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn corners_are_excluded_from_all_edges() {
        let displays = [RECT {
            left: -100,
            top: 0,
            right: 2780,
            bottom: 1800,
        }];
        let near = |point, pos| is_near_corner(point, &displays, pos);
        for (x, pos) in [(-100, Position::Left), (2779, Position::Right)] {
            assert!(near((x, 0), pos));
            assert!(near((x, 149), pos));
            assert!(!near((x, 150), pos));
            assert!(!near((x, 1649), pos));
            assert!(near((x, 1650), pos));
        }
        assert!(near((49, 0), Position::Top));
        assert!(!near((50, 0), Position::Top));
        assert!(!near((5000, 900), Position::Left));
    }
}
