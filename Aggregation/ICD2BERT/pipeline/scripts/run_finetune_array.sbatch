#!/bin/bash
#SBATCH --partition=main
#SBATCH --time=1-00:00:00
#SBATCH --job-name=behrt_finetune_array
#SBATCH --output=logs/finetune_%A_%a.out
#SBATCH --error=logs/finetune_%A_%a.err
#SBATCH --mail-user=yaelbu@post.jce.ac.il
#SBATCH --mail-type=ALL
#SBATCH --gpus=1
#SBATCH --mem=32G
#SBATCH --cpus-per-task=8
#SBATCH --array=0-2%3

export PYTHONUNBUFFERED=1
export PYTORCH_CUDA_ALLOC_CONF=expandable_segments:True
set -e

mkdir -p logs results

echo "==================== Fine-Tuning Job Info ===================="
echo "Date               : $(date)"
echo -e "SLURM_JOBID        :\t $SLURM_JOB_ID"
echo -e "SLURM_ARRAY_TASK_ID:\t $SLURM_ARRAY_TASK_ID"
echo -e "SLURM_JOB_NODELIST :\t $SLURM_JOB_NODELIST"
echo "=============================================================="

module load anaconda
eval "$(conda shell.bash hook)"
conda activate behrt_env

DATA_DIR="data"
MAPPING_FILE="mapping_snomed_depth3_production_clean.csv"

# 0 -> mimic | 1 -> omop_raw | 2 -> omop_aggregated
MODES=("mimic" "omop_raw" "omop_aggregated")
CURRENT_MODE=${MODES[$SLURM_ARRAY_TASK_ID]}

EXTRA_ARGS=""
if [ "$CURRENT_MODE" == "omop_aggregated" ]; then
    if [ ! -f "$MAPPING_FILE" ] && [ -f "$DATA_DIR/$MAPPING_FILE" ]; then
        MAPPING_FILE="$DATA_DIR/$MAPPING_FILE"
    fi
    if [ ! -f "$MAPPING_FILE" ]; then
        echo "Error: Mapping CSV '$MAPPING_FILE' not found!"
        exit 1
    fi
    EXTRA_ARGS="--mapping_csv $MAPPING_FILE"
fi

echo ">>> Launching End-to-End Fine-Tuning for mode: $CURRENT_MODE"
python -u src/finetune_behrt.py \
    --mode "$CURRENT_MODE" \
    --data_dir "$DATA_DIR" \
    $EXTRA_ARGS \
    --epochs 20 \
    --batch_size 64 \
    --lr 3e-5 \
    --patience 5 \
    --output_dir results

echo "=============================================================="
echo "Fine-Tuning Task $SLURM_ARRAY_TASK_ID ($CURRENT_MODE) finished at: $(date)"
echo "=============================================================="
```[cite: 6]

### פקודות שיגור ומעקב:
```bash
conda deactivate
sbatch run_finetune_array.sbatch
squeue -u $USER
```[cite: 6]