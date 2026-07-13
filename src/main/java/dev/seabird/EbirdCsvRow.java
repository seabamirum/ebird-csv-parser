package dev.seabird;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;

import lombok.EqualsAndHashCode;
import lombok.EqualsAndHashCode.Include;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.ToString;

/**
 * Represents a single observation row parsed from an eBird CSV export file.
 * <p>
 * Each instance corresponds to one line of the CSV (excluding the header),
 * capturing the species observed, the location and time of the observation,
 * and associated checklist metadata.
 * <p>
 * Equality and hash code are based only on {@link #sciName}, {@link #locId},
 * and {@link #dateTime()} (see {@code @Include} annotations), meaning two rows
 * are considered equal if they represent the same species observed at the
 * same location and date/time.
 */
@Getter
@Setter
@NoArgsConstructor
@EqualsAndHashCode(onlyExplicitlyIncluded=true)
@ToString
public class EbirdCsvRow 
{
	private String subId;
	private String commonName;
	@Include private String sciName;
	private Double taxonOrder;
	private String count;
	private String subnat1Code;
	private String subnat2Name;
	@Include private String locId;
	private String locName;
	private Double lat;
	private Double lng;
	private LocalDate date;
	private LocalTime time;
	private String protocol;
	private Integer duration;
	private Boolean completeChecklist;
	private Double distanceKm;
	private Double areaHa;
	private Integer partySize;
	private String breedingCode;
	
	//space-separated String in the CSV
	private List<Long> assetIds = new ArrayList<>();
	
	/**
	 * Returns the combined date and time of the observation.
	 * <p>
	 * If no {@link #time} was recorded, defaults to the start of the {@link #date}
	 * (i.e. midnight). Annotated with {@code @Include} so this derived value — not
	 * the raw {@link #date} and {@link #time} fields individually — participates
	 * in {@link #equals(Object)} and {@link #hashCode()}.
	 *
	 * @return the observation's date and time as a {@link LocalDateTime}
	 */
	@Include
	public LocalDateTime dateTime()
	{
		if (time == null)
			return date.atStartOfDay();
		
		return date.atTime(time);
	}
	
}
