import 'package:anymex/l10n/l10n_extension.dart';
import 'package:get/get.dart';
import 'package:anymex/utils/function.dart';
import 'package:anymex/widgets/common/cloudflare_webview.dart';
import 'package:anymex/widgets/non_widgets/snackbar.dart';
import 'package:flutter/material.dart';
import 'package:rhttp/rhttp.dart';

class LogInterceptor extends Interceptor {
  @override
  Future<InterceptorResult<HttpRequest>> beforeRequest(
    HttpRequest request,
  ) async {
    return Interceptor.next(request);
  }

  @override
  Future<InterceptorResult<HttpResponse>> afterResponse(
    HttpResponse response,
  ) async {
    final cloudflare = [403, 503].contains(response.statusCode) &&
        ["cloudflare-nginx", "cloudflare"]
            .contains(response.headerMap['server']?.toLowerCase());

    if (cloudflare) {
      snackBar(
        Get.context!.l10n.detectedCloudflareProtectionTapTo,
        title: 'Cloudflare',
        icon: Icons.warning_amber_rounded,
        iconColor: const Color(0xFFFFB74D),
        onTap: () {
          navigate(() => CloudflareBypassWebView(url: response.request.url.toString()));
        },
      );
    }

    return Interceptor.next();
  }

  @override
  Future<InterceptorResult<RhttpException>> onError(
    RhttpException exception,
  ) async {
    return Interceptor.next();
  }
}
