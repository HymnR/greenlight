// SPDX-License-Identifier: GPL-3.0-or-later
use mzd_protocol::{RadioBand, VehicleRegion};

fn main() {
    for region in [
        VehicleRegion::Unknown,
        VehicleRegion::NorthAmerica,
        VehicleRegion::Europe,
        VehicleRegion::Japan,
    ] {
        let channels = (87_500u32..=107_750).step_by(250);
        let total = channels.clone().count();
        let accepted = channels
            .filter(|&khz| RadioBand::Fm.is_valid_frequency(region, khz))
            .count();
        println!(
            "Thai FM grid {region:?}: {accepted}/{total} accepted, FM 88 accepted = {}",
            RadioBand::Fm.is_valid_frequency(region, 88_000)
        );
    }
}
