#![cfg_attr(windows, windows_subsystem = "windows")]

fn main() -> eframe::Result {
    let options = eframe::NativeOptions {
        viewport: eframe::egui::ViewportBuilder::default()
            .with_inner_size([520.0, 380.0])
            .with_title("p2ps"),
        ..Default::default()
    };
    eframe::run_native(
        "p2ps",
        options,
        Box::new(|_| Ok(Box::new(p2ps::ui::App::new()?))),
    )
}
