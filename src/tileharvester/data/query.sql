-- Euclid DR1 weak lensing catalogue query
-- Tile filtering and optional row limit are injected programmatically by download.py.
-- Placeholders: {limit_clause} → "TOP N" or "", {tile_filter} → "AND tile_index = N" or ""
SELECT {limit_clause}
    she_lensmc_raw_perexp.object_id,
    she_lensmc_raw_perexp.pointing_id,
    she_lensmc_raw_perexp.she_psf_fov_x,
    she_lensmc_raw_perexp.she_psf_fov_y,
    she_lensmc_raw_perexp.she_psf_e1,
    she_lensmc_raw_perexp.she_psf_e2,
    she_lensmc_raw.she_lensmc_psf_e1,
    she_lensmc_raw.she_lensmc_psf_e2,
    she_lensmc_raw.she_lensmc_re,
    she_lensmc_raw.she_lensmc_ra,
    she_lensmc_raw.she_lensmc_dec,
    she_lensmc_raw.she_lensmc_e1,
    she_lensmc_raw.she_lensmc_e2,
    she_lensmc_raw.she_lensmc_weight,
    phz.phz_mode_1,
    phz.flux_vis_unif,
    phz.flux_g_ext_decam_unif,
    phz.flux_i_ext_decam_unif,
    phz.phz_weight,
    mer_morph.flux_radius,
    mer_cat.tile_index,
    mer_cat.patch_id_list
FROM catalogue.she_lens_mc_final AS she_lensmc_raw_perexp
JOIN catalogue.she_lens_mc AS she_lensmc_raw
    ON she_lensmc_raw_perexp.object_id = she_lensmc_raw.object_id
JOIN catalogue.phz_photo_z_wide AS phz
    ON she_lensmc_raw_perexp.object_id = phz.object_id
JOIN catalogue.mer_morphology_wide_survey AS mer_morph
    ON she_lensmc_raw_perexp.object_id = mer_morph.object_id
JOIN catalogue.mer_catalogue_wide_survey AS mer_cat
    ON she_lensmc_raw_perexp.object_id = mer_cat.object_id
WHERE
    phz.phz_flags = 0
    AND mer_cat.flux_detection_total / mer_cat.fluxerr_detection_total > 5
    AND mer_cat.det_quality_flag IN (0, 1, 2, 3, 512, 513, 514, 515)
    AND mer_cat.spurious_flag = 0
    AND phz.flux_vis_unif <= 575.44
    AND phz.flux_vis_unif >= 0.57544
    AND she_lensmc_raw.she_lensmc_weight > 0.0
    {tile_filter}
ORDER BY she_lensmc_raw_perexp.object_id
