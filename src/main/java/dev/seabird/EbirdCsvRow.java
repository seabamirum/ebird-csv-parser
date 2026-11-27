package dev.seabird;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.List;
import java.util.Objects;

import lombok.Builder;

/**
 * A single observation from an eBird CSV export.
 * Equality uses only the scientific name, location ID and date/time.
 */
@Builder
public record EbirdCsvRow(
        String subId,
        String commonName,
        String sciName,
        double taxonOrder,
        String count,            // may be non-numeric, e.g. "X"
        String subnat1Code,
        String subnat2Name,
        String locId,
        String locName,
        double lat,
        double lng,
        LocalDate date,
        LocalTime time,          // nullable
        String protocol,
        int duration,            // 0 if blank
        boolean completeChecklist,
        Double distanceKm,       // nullable
        Double areaHa,           // nullable
        Integer partySize,       // nullable
        String breedingCode,     // nullable
        List<Long> assetIds) {

    public EbirdCsvRow {
        Objects.requireNonNull(sciName, "sciName");
        Objects.requireNonNull(locId, "locId");
        Objects.requireNonNull(date, "date");
        assetIds = assetIds == null ? List.of() : List.copyOf(assetIds);
    }

    /** Observation date and time, using midnight if no time was recorded. */
    public LocalDateTime dateTime() {
        return time == null ? date.atStartOfDay() : date.atTime(time);
    }

    @Override
    public boolean equals(Object o) {
        return this == o || o instanceof EbirdCsvRow other
                && sciName.equals(other.sciName)
                && locId.equals(other.locId)
                && dateTime().equals(other.dateTime());
    }

    @Override
    public int hashCode() {
        return Objects.hash(sciName, locId, dateTime());
    }
}