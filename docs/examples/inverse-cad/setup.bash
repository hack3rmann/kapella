#!/usr/bin/env bash
set -euo pipefail

test -x /opt/gml_private/side_projects/inverse_CAD/icad_opt
printf '%s' '{
optimizer_version:i = 3
repair {
enabled:b = true
sealed_path:b = true
voxel_resolution:i = 512
}
target {
voxel_size:i = 512
sdf_points:i = 250000
sdf_distance_limit:r = 0.025
sample_count:i = 250000
}
genetic {
n_best:i = 2
pop_size:i = 512
elite_count:i = 16
tournament_size:i = 6
crossover_rate:r = 0.5
eval_budget:i = 50000
target_fitness:r = 0.995
multithreaded:b = true
dedup:b = true
init_max_hyp_count:i = 2500
random_rate:r = 0.05
hypothesis_rate:r = 0
reset_stagnation_gens:i = 50
reset_stagnation_thr:r = 0.01
gd_steps:i = 75
gd_batch_size:i = 256
gd_learning_rate:r = 0.0002
eval_level:i = 5
eval_samples:i = 1000000
coarse_eval_level:i = 4
coarse_eval_samples:i = 50000
iou_interval_range:r = 0.1
iou_z:r = 1.96
iou_ci_method:i = 1
iou_force_avx2:b = false
}
program {
revolve_prob:r = 0.2
}
mutations {
add_point:r = 1.5
remove_point:r = 1.5
}
hypothesis_generator {
pool {
sample_count:i = 250000
}
combiner {
primitive_overlap_thr:r = 0.9
}
detector {
type:e_PrimitiveDetectorType = SURF
plane_bitmap_resolution:i = 1024
profile_simplification_eps:r = 0.0001
plane_normal_thr:r = 0.005
sd {
max_candidates:i = 5000
eps:r = 0.001
norm_thr:r = 0.95
min_area:r = 0.0001
}
}
detector {
type:e_PrimitiveDetectorType = DIRECT
eps:r = 0.001
min_area:r = 0.0001
detect_revolve:b = true
detect_sweep:b = true
}
}
postprocess {
eliminate_dead_genes:b = true
max_iou_loss:r = 0.001
simplify_profiles:b = true
simplify_max_deviation:r = 0.005
circle_fit_max_dev:r = 0.002
simplify_attempts:i = 3
final_accept_eps:r = 0.0005
points:i = 250000
points_distance:r = 0.05
precise_samples:i = 500000
}
}' > config.blk
