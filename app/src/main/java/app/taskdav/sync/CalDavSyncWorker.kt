package app.taskdav.sync

import android.content.Context
import androidx.work.Constraints
import androidx.work.CoroutineWorker
import androidx.work.ExistingPeriodicWorkPolicy
import androidx.work.ExistingWorkPolicy
import androidx.work.NetworkType
import androidx.work.OneTimeWorkRequestBuilder
import androidx.work.PeriodicWorkRequestBuilder
import androidx.work.WorkManager
import androidx.work.WorkerParameters
import androidx.work.workDataOf
import app.taskdav.TaskDavApp
import app.taskdav.caldav.SyncMode
import java.util.concurrent.TimeUnit

class CalDavSyncWorker(
    appContext: Context,
    params: WorkerParameters,
) : CoroutineWorker(appContext, params) {
    override suspend fun doWork(): Result {
        val app = applicationContext as TaskDavApp
        val isPoll = inputData.getBoolean(KEY_POLL, false)
        return try {
            if (!app.repository.isCalDavMode() || !app.repository.accountConfigured()) {
                return Result.success()
            }
            // INCREMENTAL: only collections whose server tag changed are pulled. syncNow refreshes
            // widgets itself (polls only when something changed), so no second refresh here.
            app.repository.syncNow(SyncMode.INCREMENTAL, quiet = isPoll)
            Result.success()
        } catch (e: Exception) {
            app.accountStore.setLastSync(
                System.currentTimeMillis(),
                "Sync failed: ${e.message ?: e.javaClass.simpleName}",
            )
            Result.retry()
        }
    }

    companion object {
        const val UNIQUE_PERIODIC = "taskdav_periodic_sync"
        const val UNIQUE_ONCE = "taskdav_once_sync"
        private const val KEY_POLL = "poll"

        fun enqueuePeriodic(context: Context) {
            val constraints = Constraints.Builder()
                .setRequiredNetworkType(NetworkType.CONNECTED)
                .build()
            val request = PeriodicWorkRequestBuilder<CalDavSyncWorker>(15, TimeUnit.MINUTES)
                .setConstraints(constraints)
                .build()
            WorkManager.getInstance(context).enqueueUniquePeriodicWork(
                UNIQUE_PERIODIC,
                ExistingPeriodicWorkPolicy.KEEP,
                request,
            )
        }

        fun enqueueNow(context: Context) {
            val app = context.applicationContext
            if (app is TaskDavApp && !app.repository.isCalDavMode()) return
            val constraints = Constraints.Builder()
                .setRequiredNetworkType(NetworkType.CONNECTED)
                .build()
            val request = OneTimeWorkRequestBuilder<CalDavSyncWorker>()
                .setConstraints(constraints)
                .build()
            // APPEND_OR_REPLACE: don't cancel an in-flight sync (REPLACE could drop a push)
            WorkManager.getInstance(context).enqueueUniqueWork(
                UNIQUE_ONCE,
                ExistingWorkPolicy.APPEND_OR_REPLACE,
                request,
            )
        }

        /**
         * Foreground poll: same as enqueueNow but KEEP, so polls never pile up and
         * never run alongside a pending/in-flight sync (shares UNIQUE_ONCE with enqueueNow,
         * which APPENDs behind it, so edits still go out in order).
         */
        fun enqueuePoll(context: Context) {
            val app = context.applicationContext
            if (app is TaskDavApp && (!app.repository.isCalDavMode() || !app.repository.accountConfigured())) return
            val constraints = Constraints.Builder()
                .setRequiredNetworkType(NetworkType.CONNECTED)
                .build()
            val request = OneTimeWorkRequestBuilder<CalDavSyncWorker>()
                .setConstraints(constraints)
                .setInputData(workDataOf(KEY_POLL to true))
                .build()
            WorkManager.getInstance(context).enqueueUniqueWork(
                UNIQUE_ONCE,
                ExistingWorkPolicy.KEEP,
                request,
            )
        }

        fun cancelAll(context: Context) {
            val wm = WorkManager.getInstance(context)
            wm.cancelUniqueWork(UNIQUE_ONCE)
            wm.cancelUniqueWork(UNIQUE_PERIODIC)
        }
    }
}
