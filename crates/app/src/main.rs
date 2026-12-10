#![cfg_attr(windows, windows_subsystem = "windows")]

fn main() -> eframe::Result {
    let options = eframe::NativeOptions {
        viewport: eframe::egui::ViewportBuilder::default()
            .with_inner_size([440.0, 250.0])
            .with_min_inner_size([360.0, 200.0])
            .with_title("p2ps (BBRv3 deneme)"),
        ..Default::default()
    };
    eframe::run_native(
        "p2ps",
        options,
        Box::new(|cc| Ok(Box::new(p2ps::ui::App::new(&cc.egui_ctx)?))),
    )
}
