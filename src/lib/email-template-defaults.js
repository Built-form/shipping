'use strict';

// Built-in email templates: subject/body HTML used when emailing documents to
// suppliers/forwarders via Front. Stored in the email_templates table so ops
// can edit the copy without a deploy; migration
// 2026-09-21_11_seed_email_templates.js seeds any missing key (INSERT IGNORE,
// so an ops edit is never clobbered), and the send handlers in
// src/handlers/orders.js fall back to these if a row is missing. Subjects
// support {placeholder} tokens substituted per send (e.g. {poNumber}).
//
// The 'Supplier portal' templates are sent by the system, not from a send
// dialog: the decision email for a PI a supplier uploaded through the supplier
// portal (src/services/pi-submission-routes.js), looked up by key. Seeded by
// 2026-10-20_20_seed_supplier_pi_email_templates.js. Their body tokens are
// HTML-escaped by the sender: {poNumber} {filename} {note} {noteHtml}
// (the staff note as a paragraph, or nothing) {portalLinkHtml} (a link into
// the portal, or nothing).
//
// The 'QC Visit' templates are sent from a QC visit's Schedule tab
// (src/services/qc-visit-comms-routes.js, POST /api/v1/qc-visits/:id/email):
// qc_visit_factory proposes the date to the factory, qc_visit_inspector
// assigns the inspector, qc_visit_cancel tells either party the visit is off.
// Seeded by 2026-10-28_31_seed_qc_visit_templates.js. Body tokens are
// HTML-escaped by the sender ({lines} is already an HTML list): {ref}
// {supplier} {factory} {factoryAddress} {factoryContact} {visitDate} {window}
// {windowUk} {inspector} {inspectorCompany} {lines} {productionState}
// {reportDeadline} {escalation} {availabilityLink}. {availabilityLink} is a
// whole paragraph (the "tick the days you could attend" lead-in and the
// supplier-portal link, docs/qc-availability.md) when the proposal is sent
// with "Include availability link", and nothing otherwise; a template without
// the token still gets the paragraph appended, so stored templates seeded
// before it existed keep working. {scheduleLink} is the same for the
// inspector's no-login schedule page (docs/qc-schedule-link.md: every product
// with its QC documents and files), when sent with "Include schedule link".
// qc_visit_update tells either party the products changed since the last
// email; its {changes} is an HTML list of the added, removed and changed lines
// (seeded by 2026-11-03_11_qc_visit_update_template.js).

const QC_VISIT_TOKENS = '{ref} {supplier} {factory} {factoryAddress} {factoryContact} {visitDate} {window} {windowUk} {inspector} {inspectorCompany} {lines} {productionState} {reportDeadline} {escalation} {availabilityLink} {scheduleLink}';

const DEFAULT_EMAIL_TEMPLATES = [
    {
        key: 'purchase_order',
        name: 'Purchase Order',
        category: 'Purchasing',
        description: 'Emailed to a supplier with a PO PDF attached. Tokens: {poNumber}.',
        subject: '{poNumber}',
        bodyHtml: [
            '<div style="font-family:Helvetica,Arial,sans-serif;font-size:14px;color:#222;line-height:1.5;">',
            '<p>Greetings,</p>',
            '<p>Please see attached PO. Please send back a PI. I will send artwork shortly.</p>',
            '<p>Thank you.</p>',
            '<p>Kind Regards,<br>Operations Team.<br>JFA Medical Ltd.</p>',
            '</div>',
        ].join(''),
    },
    {
        // The PO send no longer attaches the PDF: the sender appends the portal
        // block (button to the PO, how to register; src/lib/po-portal-email.js)
        // under this body, so the copy here only has to explain it.
        key: 'purchase_order_portal',
        name: 'Purchase Order (supplier portal)',
        category: 'PO',
        description: 'Emailed to a supplier when a PO PDF is published: no attachment, the PDF is on the supplier portal. A button to the PO and registration instructions are appended automatically. Tokens: {poNumber} {version}.',
        subject: 'New PO {poNumber} – on the supplier portal / 新采购订单',
        bodyHtml: [
            '<div style="font-family:Helvetica,Arial,sans-serif;font-size:14px;color:#222;line-height:1.5;">',
            '<p>Greetings,</p>',
            '<p>We have published a new PDF of purchase order <strong>{poNumber}</strong> (version {version}). It is not attached to this email: please sign in to our supplier portal and download it from the order\'s page. The latest version is always kept there.</p>',
            '<p>Please review it and send back a PI. You can upload the PI on the order\'s page in the portal. I will send artwork shortly.</p>',
            '<p>您好，</p>',
            '<p>我们已发布采购订单 <strong>{poNumber}</strong> 的新 PDF（第 {version} 版）。本邮件不附带该文件：请登录我们的供应商门户，在该订单页面下载。门户中始终保存最新版本。</p>',
            '<p>请查阅后回传形式发票（PI），您可以在门户中该订单的页面上传 PI。我们稍后会发送图稿。</p>',
            '<p>Thank you. / 谢谢。</p>',
            '<p>Kind Regards,<br>Operations Team.<br>JFA Medical Ltd.</p>',
            '</div>',
        ].join(''),
    },
    {
        // A sample order's send (docs/sample-orders.md, "Sending it"): the same
        // portal-link email as a PO's, with a sample's asks. Nothing here about
        // a PI to send back or artwork to come, and nothing about the price: a
        // sample may or may not be charged for, and the PDF says which.
        key: 'sample_order_portal',
        name: 'Sample Order (supplier portal)',
        category: 'PO',
        description: 'Emailed to a supplier when a sample order PDF is published: no attachment, the PDF is on the supplier portal. A button to the order and registration instructions are appended automatically. Tokens: {poNumber} {version}.',
        subject: 'Sample order {poNumber} – on the supplier portal / 样品订单',
        bodyHtml: [
            '<div style="font-family:Helvetica,Arial,sans-serif;font-size:14px;color:#222;line-height:1.5;">',
            '<p>Greetings,</p>',
            '<p>We have published sample order <strong>{poNumber}</strong> (version {version}). It is not attached to this email: please sign in to our supplier portal and download the PDF from the order\'s page. It lists the samples we are asking for.</p>',
            '<p>Please send the samples by courier, with the order number {poNumber} written on the parcel. Once they have left, open the order in the portal and choose <strong>Mark as sent</strong>, with the courier and tracking number if you have them. If there is an invoice for the samples or the postage, please upload it on the same page.</p>',
            '<p>您好，</p>',
            '<p>我们已发布样品订单 <strong>{poNumber}</strong>（第 {version} 版）。本邮件不附带该文件：请登录我们的供应商门户，在该订单页面下载 PDF，其中列出了我们需要的样品。</p>',
            '<p>请通过快递寄出样品，并在包裹上注明订单号 {poNumber}。寄出后，请在门户中打开该订单并点击<strong>“标记为已寄出”</strong>，如有快递公司和运单号请一并填写。如样品或运费有发票，请在同一页面上传。</p>',
            '<p>Thank you. / 谢谢。</p>',
            '<p>Kind Regards,<br>Operations Team.<br>JFA Medical Ltd.</p>',
            '</div>',
        ].join(''),
    },
    {
        key: 'draft_container_quote',
        name: 'Delivery Quote Request',
        category: 'Logistics',
        description: 'Emailed to a freight forwarder with a draft container PDF attached. Tokens: {draftContainerName}.',
        subject: 'Delivery Quote Request – {draftContainerName}',
        bodyHtml: [
            '<div style="font-family:Helvetica,Arial,sans-serif;font-size:14px;color:#222;line-height:1.5;">',
            '<p>Greetings,</p>',
            '<p>Please see attached our delivery quote request. Could you please provide a quote for shipping the listed goods to our UK warehouse?</p>',
            '<p>Thank you.</p>',
            '<p>Kind Regards,<br>Operations Team.<br>JFA Medical Ltd.</p>',
            '</div>',
        ].join(''),
    },
    {
        // The signed-PI send no longer attaches the file either: the sender
        // appends its portal block (signedPiPortalBlockHtml,
        // src/lib/po-portal-email.js) under this body. Reworded in place by
        // 2026-11-12_30_reword_signed_pi_template.js, which holds the wording
        // it replaced ("Please find attached ...").
        key: 'purchase_order_signed_pi',
        name: 'Signed Proforma Invoice',
        category: 'Purchasing',
        description: 'Emailed to a supplier when a signed proforma invoice (PI_signed) is sent: no attachment, the file is on the supplier portal. A button to the order and registration instructions are appended automatically. Tokens: {poNumber}.',
        subject: 'Signed PI – {poNumber} – on the supplier portal / 已签署的形式发票',
        bodyHtml: [
            '<div style="font-family:Helvetica,Arial,sans-serif;font-size:14px;color:#222;line-height:1.5;">',
            '<p>Greetings,</p>',
            '<p>We have signed the proforma invoice for purchase order <strong>{poNumber}</strong>. It is not attached to this email: please sign in to our supplier portal and download it from the order\'s page, for your records.</p>',
            '<p>您好，</p>',
            '<p>我们已签署采购订单 <strong>{poNumber}</strong> 的形式发票。本邮件不附带该文件：请登录我们的供应商门户，在该订单页面下载留存。</p>',
            '<p>Thank you. / 谢谢。</p>',
            '<p>Kind Regards,<br>Operations Team.<br>JFA Medical Ltd.</p>',
            '</div>',
        ].join(''),
    },
    {
        key: 'quality_assurance',
        name: 'Quality Assurance',
        category: 'Quality',
        description: 'Emailed to a QC inspector/supplier with a quality assurance sheet attached. Tokens: {ref}.',
        subject: 'Quality Assurance – {ref}',
        bodyHtml: [
            '<div style="font-family:Helvetica,Arial,sans-serif;font-size:14px;color:#222;line-height:1.5;">',
            '<p>Greetings,</p>',
            '<p>Please see attached our quality assurance sheet. Could you please carry out QC inspection on the listed items per the QC Units indicated?</p>',
            '<p>Thank you.</p>',
            '<p>Kind Regards,<br>Operations Team.<br>JFA Medical Ltd.</p>',
            '</div>',
        ].join(''),
    },
    {
        key: 'supplier_pi_imported',
        name: 'Supplier PI accepted',
        category: 'Supplier portal',
        description: 'Sent automatically to the supplier when a PI they uploaded in the supplier portal is accepted. Tokens: {poNumber} {filename} {note} {noteHtml} {portalLinkHtml}.',
        subject: 'PI accepted – {poNumber}',
        bodyHtml: [
            '<div style="font-family:Helvetica,Arial,sans-serif;font-size:14px;color:#222;line-height:1.5;">',
            '<p>Greetings,</p>',
            '<p>Thank you. We have accepted your proforma invoice <strong>{filename}</strong> for {poNumber}.</p>',
            '<p>您好，</p>',
            '<p>谢谢。我们已接受您为 {poNumber} 上传的形式发票 <strong>{filename}</strong>。</p>',
            '{noteHtml}',
            '{portalLinkHtml}',
            '<p>Kind Regards,<br>Operations Team.<br>JFA Medical Ltd.</p>',
            '</div>',
        ].join(''),
    },
    {
        key: 'supplier_pi_rejected',
        name: 'Supplier PI not accepted',
        category: 'Supplier portal',
        description: 'Sent automatically to the supplier when a PI they uploaded in the supplier portal is not accepted, with the reason and a link to upload a corrected one. Tokens: {poNumber} {filename} {note} {noteHtml} {portalLinkHtml}.',
        subject: 'PI not accepted – {poNumber}',
        bodyHtml: [
            '<div style="font-family:Helvetica,Arial,sans-serif;font-size:14px;color:#222;line-height:1.5;">',
            '<p>Greetings,</p>',
            '<p>We could not accept your proforma invoice <strong>{filename}</strong> for {poNumber}. Please see the reason below, and upload a corrected PI in the supplier portal.</p>',
            '<p>您好，</p>',
            '<p>很抱歉，我们未能接受您为 {poNumber} 上传的形式发票 <strong>{filename}</strong>。请查看以下原因，并在供应商门户中上传更正后的形式发票。</p>',
            '{noteHtml}',
            '{portalLinkHtml}',
            '<p>Kind Regards,<br>Operations Team.<br>JFA Medical Ltd.</p>',
            '</div>',
        ].join(''),
    },
    {
        key: 'qc_visit_factory',
        name: 'QC visit – proposal to factory',
        category: 'QC Visit',
        description: `Emailed to the factory to propose a QC inspection date, with the calendar invite attached. Tokens: ${QC_VISIT_TOKENS}.`,
        subject: 'QC inspection {ref} – proposed for {visitDate}',
        bodyHtml: [
            '<div style="font-family:Helvetica,Arial,sans-serif;font-size:14px;color:#222;line-height:1.5;">',
            '<p>Hello,</p>',
            '<p>We would like to arrange a quality inspection at your factory. The proposed details are below.</p>',
            '<p><strong>Reference:</strong> {ref}<br>',
            '<strong>Date:</strong> {visitDate}<br>',
            '<strong>Time:</strong> {window}<br>',
            '<strong>Factory:</strong> {factory}<br>',
            '<strong>Address:</strong> {factoryAddress}<br>',
            '<strong>Inspector:</strong> {inspector}</p>',
            '<p><strong>Products to be inspected:</strong></p>',
            '{lines}',
            '<p><strong>Production state expected on the day:</strong> {productionState}. Please have the goods ready and accessible, with someone available to open cartons and help the inspector.</p>',
            '{availabilityLink}',
            '<p>Please confirm this date by replying to this email, or in the supplier portal using your PO number and portal code. If the date does not suit you, reply with a date that does.</p>',
            '<p>您好，</p>',
            '<p>我们希望安排到贵厂进行验货（编号 {ref}），详情如上：日期 {visitDate}，时间 {window}。</p>',
            '<p>验货当天货物应达到的状态：{productionState}。请提前备好货物，并安排人员协助开箱。</p>',
            '<p>请回复此邮件确认日期，或使用 PO 号和门户代码在供应商门户中确认。如该日期不合适，请回复可行的日期。</p>',
            '<p>Kind Regards,<br>Operations Team.<br>JFA Medical Ltd.</p>',
            '</div>',
        ].join(''),
    },
    {
        key: 'qc_visit_inspector',
        name: 'QC visit – inspector assignment',
        category: 'QC Visit',
        description: `Emailed to the inspector with the calendar invite and a link to the schedule page ({scheduleLink}): every product to inspect with its current China factory QC documents in JFPRO (QA documents, stage "China Agent — factory QC") and the visit's own files. The documents can still be attached instead. Needs no manual fields. Tokens: ${QC_VISIT_TOKENS}.`,
        subject: 'QC inspection assignment {ref} – {factory}, {visitDate}',
        bodyHtml: [
            '<div style="font-family:Helvetica,Arial,sans-serif;font-size:14px;color:#222;line-height:1.5;">',
            '<p>Hello {inspector},</p>',
            '<p>Please carry out the inspection below for us, following the QC documents for each product.</p>',
            '{scheduleLink}',
            '<p><strong>Reference:</strong> {ref}<br>',
            '<strong>Date:</strong> {visitDate}<br>',
            '<strong>Time:</strong> {window}<br>',
            '<strong>Supplier:</strong> {supplier}<br>',
            '<strong>Factory:</strong> {factory}<br>',
            '<strong>Address:</strong> {factoryAddress}<br>',
            '<strong>Factory contact:</strong> {factoryContact}</p>',
            '<p><strong>Products to inspect:</strong></p>',
            '{lines}',
            '<p><strong>Production state expected:</strong> {productionState}</p>',
            '<p><strong>Report:</strong> please send your full report, with photos, within {reportDeadline} of finishing the inspection.</p>',
            '<p><strong>Escalation:</strong> {escalation}</p>',
            '{availabilityLink}',
            '<p>Please reply to confirm you can attend on this date.</p>',
            '<p>Kind Regards,<br>Operations Team.<br>JFA Medical Ltd.</p>',
            '</div>',
        ].join(''),
    },
    {
        key: 'qc_visit_cancel',
        name: 'QC visit – cancellation',
        category: 'QC Visit',
        description: `Emailed to the factory or the inspector when a QC visit is cancelled, with a calendar cancellation attached. Tokens: ${QC_VISIT_TOKENS}.`,
        subject: 'Cancelled: QC inspection {ref} on {visitDate}',
        bodyHtml: [
            '<div style="font-family:Helvetica,Arial,sans-serif;font-size:14px;color:#222;line-height:1.5;">',
            '<p>Hello,</p>',
            '<p>The quality inspection <strong>{ref}</strong> planned for {visitDate} ({window}) at {factory} has been cancelled. Please disregard our earlier email about this visit and remove it from your calendar.</p>',
            '<p>We will contact you again if a new date is needed. Sorry for any inconvenience.</p>',
            '<p>您好，</p>',
            '<p>原定于 {visitDate}（{window}）在 {factory} 进行的验货 <strong>{ref}</strong> 已取消。请忽略我们之前关于此次验货的邮件，并将其从日历中删除。</p>',
            '<p>如需重新安排，我们会再与您联系。给您带来不便，敬请谅解。</p>',
            '<p>Kind Regards,<br>Operations Team.<br>JFA Medical Ltd.</p>',
            '</div>',
        ].join(''),
    },
    {
        key: 'qc_visit_update',
        name: 'QC visit – products updated',
        category: 'QC Visit',
        description: `Emailed to the factory or the inspector when the products of a QC visit changed after an earlier email: {changes} lists what was added, removed or changed since that party's last email, {lines} the full list now. The inspector's copy can carry the schedule link. Tokens: ${QC_VISIT_TOKENS} {changes}.`,
        subject: 'Updated: QC inspection {ref} – products changed',
        bodyHtml: [
            '<div style="font-family:Helvetica,Arial,sans-serif;font-size:14px;color:#222;line-height:1.5;">',
            '<p>Hello,</p>',
            '<p>The products for quality inspection <strong>{ref}</strong> ({visitDate}, {window}) at {factory} have changed since our last email.</p>',
            '<p><strong>What changed:</strong></p>',
            '{changes}',
            '<p><strong>Products to inspect now:</strong></p>',
            '{lines}',
            '{scheduleLink}',
            '<p>Please reply to confirm you have seen this update.</p>',
            '<p>您好，</p>',
            '<p>验货 <strong>{ref}</strong>（{visitDate}，{window}，{factory}）的产品自我们上次邮件后有变更，变更内容及现需验货的产品清单见上文。请回复确认已收到此更新。</p>',
            '<p>Kind Regards,<br>Operations Team.<br>JFA Medical Ltd.</p>',
            '</div>',
        ].join(''),
    },
];

// The templates the supplier-portal PI decision email uses (seeded by their own migration).
const SUPPLIER_PI_TEMPLATE_KEYS = ['supplier_pi_imported', 'supplier_pi_rejected'];

// The QC visit emails (seeded by 2026-10-28_31_seed_qc_visit_templates.js).
// qc_visit_update arrived later, seeded by 2026-11-03_11_qc_visit_update_template.js.
const QC_VISIT_TEMPLATE_KEYS = ['qc_visit_factory', 'qc_visit_inspector', 'qc_visit_cancel', 'qc_visit_update'];

// The PO send's portal-link email (seeded by 2026-11-03_20_seed_po_portal_template.js).
const PO_PORTAL_TEMPLATE_KEY = 'purchase_order_portal';

// The same send for a sample order (seeded by 2026-11-25_30_seed_sample_order_portal_template.js).
const SAMPLE_ORDER_PORTAL_TEMPLATE_KEY = 'sample_order_portal';

// The signed-PI send's email (reworded by 2026-11-12_30_reword_signed_pi_template.js).
const SIGNED_PI_TEMPLATE_KEY = 'purchase_order_signed_pi';

// "A file is waiting for you on the portal" (src/services/file-transfer-routes.js;
// seeded by 2026-11-04_20_seed_file_transfer_template.js). Kept apart from the
// list above so the older seed migrations, which iterate it, never pick it up.
const FILE_TRANSFER_TEMPLATE_KEY = 'file_transfer_portal';
const FILE_TRANSFER_TEMPLATE = {
    key: FILE_TRANSFER_TEMPLATE_KEY,
    name: 'Supplier portal: file sent',
    category: 'Supplier portal',
    description: 'Sent automatically to a supplier’s portal users when our team send them a file through ShipLine (SUPPLIER PORTAL > Files). Tokens: {supplierName} {filename} {note} {noteHtml} {portalLinkHtml}.',
    subject: 'A file for you on the supplier portal – {filename}',
    bodyHtml: [
        '<div style="font-family:Helvetica,Arial,sans-serif;font-size:14px;color:#222;line-height:1.5;">',
        '<p>Greetings,</p>',
        '<p>We have sent you a file, <strong>{filename}</strong>, on the supplier portal. Sign in and open <strong>Files</strong> to download it.</p>',
        '<p>您好，</p>',
        '<p>我们已通过供应商门户向您发送文件 <strong>{filename}</strong>。请登录后打开“文件传输”下载。</p>',
        '{noteHtml}',
        '{portalLinkHtml}',
        '<p>Kind Regards,<br>Operations Team.<br>JFA Medical Ltd.</p>',
        '</div>',
    ].join(''),
};

// In the list too, so getEmailTemplate's in-code fallback knows it before the
// seed has run (the generic seed, 2026-09-21_11, has long been applied and
// never runs again; a brand-new server gets it from there, INSERT IGNORE).
DEFAULT_EMAIL_TEMPLATES.push(FILE_TRANSFER_TEMPLATE);

// "Please confirm the final artwork" (src/services/artwork-confirmation-routes.js,
// docs/artwork-confirmations.md; seeded by
// 2026-11-11_20_seed_artwork_confirmation_template.js; reworded by
// 2026-11-11_30, 2026-11-11_40 and 2026-11-11_50). Sent from a PO in
// ShipLine (category 'Artwork'). The sender appends a fixed block under this
// body: the items asked about and the "Confirm artwork" button, whose link
// carries the request's token and needs no sign-in. {lines} is an HTML list of
// those items; {poNumber} and {supplier} are HTML-escaped by the sender. A tick
// fills the line's artwork_confirmed_by_supplier.
const ARTWORK_CONFIRMATION_TEMPLATE_KEY = 'artwork_confirmation';
const ARTWORK_CONFIRMATION_TEMPLATE = {
    key: ARTWORK_CONFIRMATION_TEMPLATE_KEY,
    name: 'Artwork Confirmed',
    category: 'Artwork',
    description: 'Emailed to a supplier to tell them the final artwork of a PO’s items is approved and to ask them to acknowledge it per item. A "Confirm artwork received" button is appended automatically: it opens a page on the supplier portal (no sign-in) where they tick each item, and each tick marks the line as artwork-confirmed by the supplier. Tokens: {poNumber} {supplier} {lines}.',
    subject: 'Final artwork approved – {poNumber} – please confirm receipt / 最终图稿已批准，请确认收到',
    bodyHtml: [
        '<div style="font-family:Helvetica,Arial,sans-serif;font-size:14px;color:#222;line-height:1.5;">',
        '<p>Greetings,</p>',
        '<p>We confirm that the final artwork for the selected items under <strong>{poNumber}</strong> has been reviewed and approved.</p>',
        '<p>Please proceed accordingly and ensure that all cartons are assembled using glue rather than staples.</p>',
        '<p>Kindly click the button below to view the list of approved items and tick the checkbox next to each item to acknowledge receipt and confirm that the final artwork approval has been received and noted.</p>',
        '<p>您好，</p>',
        '<p>我们确认，采购订单 <strong>{poNumber}</strong> 项下所选产品的最终图稿已审核并批准。</p>',
        '<p>请据此安排后续工作，并确保所有纸箱均使用胶水粘合，不要使用钉子（订书钉）。</p>',
        '<p>请点击下方按钮查看已批准产品的清单，并勾选每个产品旁的复选框，以确认收到，并表明贵方已收到并知悉我们的最终图稿批准。</p>',
        '<p>Kind regards, / 此致敬礼<br>Operations Team.</p>',
        '</div>',
    ].join(''),
};
DEFAULT_EMAIL_TEMPLATES.push(ARTWORK_CONFIRMATION_TEMPLATE);

// The Request to send (a supplier's packing list for one container) when it
// goes out as a link to the supplier portal instead of attachments
// (src/lib/request-to-send-portal.js, docs/request-to-send-portal.md; seeded by
// 2026-11-13_20_seed_request_to_send_portal_template.js). Category 'Supplier
// Quote' is what ShipLine's Request to send dialog offers templates by. The
// sender appends a fixed block under this body: the button to the portal's
// Requests to send page and how to register. [etd:date] and [port:port] are
// fields the SENDER fills in before sending (ShipLine substitutes them, and
// also sends them as `fields`, which is what the portal shows beside the PDF);
// {draftContainerName} is filled in by ShipLine too.
const REQUEST_TO_SEND_PORTAL_TEMPLATE_KEY = 'request_to_send_portal';
const REQUEST_TO_SEND_PORTAL_TEMPLATE = {
    key: REQUEST_TO_SEND_PORTAL_TEMPLATE_KEY,
    name: 'Request to send (supplier portal)',
    category: 'Supplier Quote',
    description: 'Emailed to a supplier with their packing list for a container: no attachment, the PDF and CSV are on the supplier portal. A button to the portal and registration instructions are appended automatically. Used when the supplier is on the portal; otherwise the request goes out with the files attached and an "attached" template should be chosen. Sender fields: [etd:date] [port:port]. Tokens: {draftContainerName}.',
    subject: 'Request to send – {draftContainerName} – on the supplier portal / 发货通知',
    bodyHtml: [
        '<div style="font-family:Helvetica,Arial,sans-serif;font-size:14px;color:#222;line-height:1.5;">',
        '<p>Hi,</p>',
        '<p>The packing list for the container with ETD <strong>[etd:date]</strong> is ready on our supplier portal. The port of departure is [port:port]. It is not attached to this email: please sign in to the portal and download it there.</p>',
        '<p>Please send the CI and PL. You can upload both on the portal.</p>',
        '<p>您好，</p>',
        '<p>预计开船日为 <strong>[etd:date]</strong> 的集装箱装箱单已发布在我们的供应商门户，起运港为 [port:port]。本邮件不附带该文件：请登录门户下载。</p>',
        '<p>请提供商业发票（CI）和装箱单（PL），两者均可在门户上传。</p>',
        '<p>Kind regards<br>JFA Medical LTD</p>',
        '</div>',
    ].join(''),
};
DEFAULT_EMAIL_TEMPLATES.push(REQUEST_TO_SEND_PORTAL_TEMPLATE);

// The same email for a NEW VERSION of a request the supplier was already sent
// (src/lib/request-to-send-portal.js requestUpdate; seeded by
// 2026-11-13_40_seed_request_to_send_update_template.js). ShipLine's dialog
// starts on it when the send is an update. The sender appends two fixed
// blocks under this body: that this version replaces the earlier one and what
// changed, then the button to the portal. {version} is this version's number.
const REQUEST_TO_SEND_UPDATE_PORTAL_TEMPLATE_KEY = 'request_to_send_update_portal';
const REQUEST_TO_SEND_UPDATE_PORTAL_TEMPLATE = {
    key: REQUEST_TO_SEND_UPDATE_PORTAL_TEMPLATE_KEY,
    name: 'Request to send: updated (supplier portal)',
    category: 'Supplier Quote',
    description: 'Emailed to a supplier when a packing list they were already sent has changed and is sent again: no attachment, the new version is on the supplier portal. A note saying which version it replaces and what changed, and a button to the portal, are appended automatically. Sender fields: [etd:date] [port:port]. Tokens: {draftContainerName} {version}.',
    subject: 'UPDATED – Request to send – {draftContainerName} – version {version} / 发货通知已更新',
    bodyHtml: [
        '<div style="font-family:Helvetica,Arial,sans-serif;font-size:14px;color:#222;line-height:1.5;">',
        '<p>Hi,</p>',
        '<p>We have updated the packing list for the container with ETD <strong>[etd:date]</strong> (port of departure: [port:port]). The new version replaces the one we sent before: please work from it. It is not attached to this email: please sign in to our supplier portal and download it there.</p>',
        '<p>您好，</p>',
        '<p>预计开船日为 <strong>[etd:date]</strong>（起运港：[port:port]）的集装箱装箱单已更新。新版本取代此前发送的版本，请以新版本为准。本邮件不附带该文件：请登录我们的供应商门户下载。</p>',
        '<p>Kind regards<br>JFA Medical LTD</p>',
        '</div>',
    ].join(''),
};
DEFAULT_EMAIL_TEMPLATES.push(REQUEST_TO_SEND_UPDATE_PORTAL_TEMPLATE);

// "Send to supplier" on a recorded payment (docs/payment-proof-send.md; seeded
// by 2026-11-16_30_seed_payment_proof_templates.js). A transfer is told as a
// deposit email and/or a balance email, and each goes out as a link to the
// supplier portal's Payments page, never with the proof attached (the user,
// 2026-11-17): two wordings. The wording says what was paid and points below
// it; the sender appends the rest under the body, so nothing is said twice:
// the button to the payment on the portal and how to register, and then what
// the payment asks for with the way to it (a deposit: each order's ready
// dates; a balance: the telex release of each container, uploaded on the
// payment's row). The figures are tokens the send fills in from the payment itself:
// {amount} {currency} {paidOn} and {paidFor} (the PO numbers or container
// numbers the supplier may be told, or a dash).
const PAYMENT_PROOF_WRAP = body => [
    '<div style="font-family:Helvetica,Arial,sans-serif;font-size:14px;color:#222;line-height:1.5;">',
    ...body,
    '<p>Kind regards<br>JFA Medical LTD</p>',
    '</div>',
].join('');
const PAYMENT_PROOF_SAID = {
    deposit: [
        '<p>Hi,</p>',
        '<p>We have sent a <strong>deposit</strong> payment of <strong>{currency} {amount}</strong> on {paidOn}, for: {paidFor}.</p>',
        '<p>您好，</p>',
        '<p>我们已于 {paidOn} 支付<strong>定金</strong> <strong>{currency} {amount}</strong>，对应：{paidFor}。</p>',
    ],
    balance: [
        '<p>Hi,</p>',
        '<p>We have sent a <strong>balance</strong> payment of <strong>{currency} {amount}</strong> on {paidOn}, for: {paidFor}.</p>',
        '<p>您好，</p>',
        '<p>我们已于 {paidOn} 支付<strong>尾款</strong> <strong>{currency} {amount}</strong>，对应：{paidFor}。</p>',
    ],
};
// [en, zh] inserted after the English and the Chinese line of PAYMENT_PROOF_SAID.
const paymentProofBody = (kind, [en, zh]) => {
    const [hi, saidEn, nihao, saidZh] = PAYMENT_PROOF_SAID[kind];
    return PAYMENT_PROOF_WRAP([hi, saidEn, `<p>${en}</p>`, nihao, saidZh, `<p>${zh}</p>`]);
};
// The one sentence after what was paid, in English and Chinese: where the proof is and what
// we ask for are said by the blocks the send appends, once, with their buttons.
const PAYMENT_PROOF_SEE_BELOW = [
    'The proof of payment, and anything we need from you for it, is below.',
    '付款凭证及需要您配合办理的事项，请见下方。',
];
const PAYMENT_PROOF_TEMPLATES = [
    {
        key: 'payment_proof_deposit_portal',
        name: 'Deposit paid',
        category: 'Payment proof',
        description: 'Emailed to a supplier when a deposit has been paid. Nothing is attached: a button to the payment on the supplier portal (where its proof is), registration instructions and a button to each order\'s ready dates are appended automatically. Tokens: {amount} {currency} {paidOn} {paidFor}.',
        subject: 'Deposit paid – {currency} {amount} – {paidFor} / 定金已付',
        bodyHtml: paymentProofBody('deposit', PAYMENT_PROOF_SEE_BELOW),
    },
    // RETIRED (2026-11-17_30_payment_proof_portal_only.js): a proof is no longer sent
    // attached. Kept here, unchanged, only because the migrations that seeded and reworded
    // it (2026-11-16_30, 2026-11-17_10) read it from this list. Nothing sends it.
    {
        key: 'payment_proof_deposit_attached',
        name: 'Deposit paid (proof attached)',
        category: 'Payment proof',
        description: 'Emailed to a supplier when a deposit has been paid and the proof of payment goes out attached to the email (the portal cannot show them the payment). The names of the attached files, a button to each order\'s ready dates on the supplier portal (where the portal can open the order for them) and a "Confirm receipt" button are appended automatically. Tokens: {amount} {currency} {paidOn} {paidFor}.',
        subject: 'Deposit paid – {currency} {amount} – {paidFor} / 定金已付',
        bodyHtml: paymentProofBody('deposit', [
            // The ready dates are entered on the portal, never asked for by reply (the
            // user, 2026-11-17): the send appends a button to each order's page.
            'The proof of payment is attached. Please confirm you have received the payment, and enter the estimated ready date of each item on our supplier portal.',
            '付款凭证见附件。请确认收款，并在我们的供应商门户填写各产品的预计完成日期。',
        ]),
    },
    {
        key: 'payment_proof_balance_portal',
        name: 'Balance paid',
        category: 'Payment proof',
        description: 'Emailed to a supplier when a balance (and any QC units paid with it) has been paid. Nothing is attached: a button to the payment on the supplier portal (where its proof is), registration instructions and, where it paid for containers, a button to upload their telex release are appended automatically. Tokens: {amount} {currency} {paidOn} {paidFor}.',
        subject: 'Balance paid – {currency} {amount} – {paidFor} / 尾款已付',
        bodyHtml: paymentProofBody('balance', PAYMENT_PROOF_SEE_BELOW),
    },
    // RETIRED, as the deposit's above.
    {
        key: 'payment_proof_balance_attached',
        name: 'Balance paid (proof attached)',
        category: 'Payment proof',
        description: 'Emailed to a supplier when a balance (and any QC units paid with it) has been paid and the proof of payment goes out attached to the email (the supplier is not on the portal, or the portal is not available). The names of the attached files and a "Confirm receipt" button are appended automatically. Tokens: {amount} {currency} {paidOn} {paidFor}.',
        subject: 'Balance paid – {currency} {amount} – {paidFor} / 尾款已付',
        bodyHtml: paymentProofBody('balance', [
            'The proof of payment is attached. Please arrange the telex release and send us the telex-released bill of lading.',
            '付款凭证见附件。请安排电放，并将电放提单发给我们。',
        ]),
    },
];
DEFAULT_EMAIL_TEMPLATES.push(...PAYMENT_PROOF_TEMPLATES);

// "Send to forwarder" (2026-11-20; docs/payment-proof-send.md, "A forwarder's
// payment"; seeded by 2026-11-20_23_seed_forwarder_payment_template.js): the
// one wording of a payment made to a freight forwarder, sent to that
// forwarder's contacts. The sender appends the button to the payment on the
// portal and how to register; nothing is asked for in return. {paidFor} is the
// container numbers. A constant of its own, NOT in PAYMENT_PROOF_TEMPLATES:
// the migrations of 2026-11-16_30 and 2026-11-17_30 read that list as it was.
const FORWARDER_PAYMENT_TEMPLATE_KEY = 'payment_proof_forwarder_portal';
const FORWARDER_PAYMENT_TEMPLATE = {
    key: FORWARDER_PAYMENT_TEMPLATE_KEY,
    name: 'Forwarder paid',
    category: 'Payment proof',
    description: 'Emailed to a freight forwarder\'s contacts when a payment to the forwarder has been made. Nothing is sent with the email: a button to the payment on the portal (where its proof is) and registration instructions are appended automatically. Tokens: {amount} {currency} {paidOn} {paidFor}.',
    subject: 'Payment sent – {currency} {amount} – {paidFor} / 款项已付',
    bodyHtml: PAYMENT_PROOF_WRAP([
        '<p>Hi,</p>',
        '<p>We have sent a payment of <strong>{currency} {amount}</strong> on {paidOn}, for containers: {paidFor}.</p>',
        '<p>The proof of payment is below.</p>',
        '<p>您好，</p>',
        '<p>我们已于 {paidOn} 支付 <strong>{currency} {amount}</strong>，对应货柜：{paidFor}。</p>',
        '<p>付款凭证请见下方。</p>',
    ]),
};
DEFAULT_EMAIL_TEMPLATES.push(FORWARDER_PAYMENT_TEMPLATE);

// Freight quotes (src/services/freight-quote-routes.js, docs/freight-quotes.md;
// seeded by 2026-11-16_20_seed_freight_templates.js), category 'Freight'. Sent
// from ShipLine's FREIGHT page to a freight forwarder. Each is the INSIDE of
// the card: the sender appends a fixed block under it (the request's facts and
// the "Enter your quote" button; the chosen sailing and the "Confirm the
// booking" button; the contents by supplier) and wraps the whole in the portal
// layout. Every token is HTML-escaped by the sender.
const FREIGHT_GREETING = '<div style="font-family:Helvetica,Arial,sans-serif;font-size:14px;color:#222;line-height:1.5;">';
const FREIGHT_SIGNOFF = '<p>Kind regards, / 此致敬礼<br>Operations Team.<br>JFA Medical Ltd.</p></div>';

const FREIGHT_QUOTE_REQUEST_TEMPLATE_KEY = 'freight_quote_request';
const FREIGHT_BOOKING_REQUEST_TEMPLATE_KEY = 'freight_booking_request';
const FREIGHT_BOOKING_CONTENTS_TEMPLATE_KEY = 'freight_booking_contents';
const FREIGHT_MOVEMENT_REQUEST_TEMPLATE_KEY = 'freight_movement_request';

const FREIGHT_TEMPLATES = [
    {
        key: FREIGHT_QUOTE_REQUEST_TEMPLATE_KEY,
        name: 'Freight quote request',
        category: 'Freight',
        description: 'Emailed to a freight forwarder to ask for sailings and prices in a date range. The request’s details and an "Enter your quote" button are appended automatically: the button opens a page on the supplier portal (no sign-in) where they list each option. Tokens: {forwarder} {windowStart} {windowEnd} {origin} {destination} {containerSize} {services}.',
        subject: 'Freight quote request – {containerSize} – sailing {windowStart} to {windowEnd} / 海运报价请求',
        bodyHtml: [
            FREIGHT_GREETING,
            '<p>Greetings,</p>',
            '<p>We would like your available sailings and prices for one <strong>{containerSize}</strong> container from <strong>{origin}</strong> to <strong>{destination}</strong>, sailing between <strong>{windowStart}</strong> and <strong>{windowEnd}</strong>.</p>',
            '<p>Please use the button below to enter each option: loading date, sailing date, transit time, ports, service and price.</p>',
            '<p>您好，</p>',
            '<p>我们需要一个 <strong>{containerSize}</strong> 集装箱从 <strong>{origin}</strong> 到 <strong>{destination}</strong> 的可用船期与价格，开船日期在 <strong>{windowStart}</strong> 至 <strong>{windowEnd}</strong> 之间。</p>',
            '<p>请点击下方按钮逐项填写：装柜日期、开船日期、航程天数、港口、服务方式和价格。</p>',
            FREIGHT_SIGNOFF,
        ].join(''),
    },
    {
        key: FREIGHT_BOOKING_REQUEST_TEMPLATE_KEY,
        name: 'Freight booking request',
        category: 'Freight',
        description: 'Emailed to a freight forwarder to ask them to book one of the sailings they quoted. The sailing’s details and a "Confirm the booking" button are appended automatically: the button opens the same page on the supplier portal, where they confirm with a booking reference or decline. Tokens: {forwarder} {sailingDate} {loadingDate} {portFrom} {portTo} {service} {containerSize} {price}.',
        subject: 'Booking request – {containerSize} – sailing {sailingDate} {portFrom} to {portTo} / 订舱请求',
        bodyHtml: [
            FREIGHT_GREETING,
            '<p>Greetings,</p>',
            '<p>Thank you for your quote. We would like to book the sailing below. Please confirm it with your booking reference using the button, or decline it if the space is no longer available.</p>',
            '<p>您好，</p>',
            '<p>感谢您的报价。我们希望预订以下船期。请点击按钮填写订舱号以确认；如舱位已无法提供，请选择拒绝。</p>',
            FREIGHT_SIGNOFF,
        ].join(''),
    },
    {
        key: FREIGHT_BOOKING_CONTENTS_TEMPLATE_KEY,
        name: 'Freight booking contents',
        category: 'Freight',
        description: 'Emailed to a freight forwarder with the contents of the container attached to a booking, broken down by supplier. The breakdown is appended automatically, and the forwarder quote PDFs and CSVs are attached. Tokens: {forwarder} {bookingRef} {sailingDate} {containerName}.',
        subject: 'Container contents – {containerName} – sailing {sailingDate} / 集装箱货物明细',
        bodyHtml: [
            FREIGHT_GREETING,
            '<p>Greetings,</p>',
            '<p>Please find below the contents of our container for the sailing of <strong>{sailingDate}</strong>, listed by supplier so each collection can be arranged. The same details are attached as PDF and CSV.</p>',
            '<p>您好，</p>',
            '<p>以下为我方 <strong>{sailingDate}</strong> 船期集装箱的货物明细，按供应商列出，以便安排各家提货。相同内容另附 PDF 与 CSV。</p>',
            FREIGHT_SIGNOFF,
        ].join(''),
    },
    {
        // Seeded by 2026-11-17_23_seed_freight_movement_template.js.
        key: FREIGHT_MOVEMENT_REQUEST_TEMPLATE_KEY,
        name: 'Freight stock movement price request',
        category: 'Freight',
        description: 'Emailed to a freight forwarder when stock movements (collections from a factory) are added to a quote request after it was sent, quoted or booked. The movements and a "Price the stock movements" button are appended automatically: the button opens the same page on the supplier portal, where they enter a price for each one. Tokens: {forwarder} {count} {windowStart} {windowEnd} {origin} {destination} {containerSize}.',
        subject: 'Stock movement price request – {containerSize} – sailing {windowStart} to {windowEnd} / 提货报价请求',
        bodyHtml: [
            FREIGHT_GREETING,
            '<p>Greetings,</p>',
            '<p>We have added the stock movements below to our request for one <strong>{containerSize}</strong> container from <strong>{origin}</strong> to <strong>{destination}</strong>. Please use the button to give us a price for each one.</p>',
            '<p>您好，</p>',
            '<p>我们为 <strong>{origin}</strong> 至 <strong>{destination}</strong> 的 <strong>{containerSize}</strong> 集装箱报价请求新增了以下提货安排。请点击下方按钮，为每一项分别报价。</p>',
            FREIGHT_SIGNOFF,
        ].join(''),
    },
];
// In the list too, so getEmailTemplate's in-code fallback knows them before
// the seed has run.
DEFAULT_EMAIL_TEMPLATES.push(...FREIGHT_TEMPLATES);

// A DELIVERY request (2026-11-24, docs/freight-quotes.md "A delivery request"): a UK
// haulier is asked to collect a container at the UK port and deliver it to the
// warehouse. Its own two templates, so the words are not a sailing's. Seeded by
// 2026-11-24_13; kept out of FREIGHT_TEMPLATES, which earlier seed migrations read.
const FREIGHT_DELIVERY_REQUEST_TEMPLATE_KEY = 'freight_delivery_request';
const FREIGHT_DELIVERY_BOOKING_TEMPLATE_KEY = 'freight_delivery_booking';
const FREIGHT_DELIVERY_TEMPLATES = [
    {
        key: FREIGHT_DELIVERY_REQUEST_TEMPLATE_KEY,
        name: 'UK delivery quote request',
        category: 'Freight',
        description: 'Emailed to a UK haulier to ask for a price to collect a container at the UK port and deliver it to the warehouse. The request’s details and an "Enter your quote" button are appended automatically: the button opens a page on the supplier portal (no sign-in) where they list each collection they can offer. Tokens: {forwarder} {windowStart} {windowEnd} {origin} {destination} {containerSize} {services}.',
        subject: 'UK delivery quote request – {containerSize} – collection {windowStart} to {windowEnd}',
        bodyHtml: [
            FREIGHT_GREETING,
            '<p>Greetings,</p>',
            '<p>We would like your price to collect one <strong>{containerSize}</strong> container from <strong>{origin}</strong> and deliver it to <strong>{destination}</strong>, collecting between <strong>{windowStart}</strong> and <strong>{windowEnd}</strong>.</p>',
            '<p>Please use the button below to enter each option: collection date, days to deliver, where you collect, where you deliver, and price.</p>',
            FREIGHT_SIGNOFF,
        ].join(''),
    },
    {
        key: FREIGHT_DELIVERY_BOOKING_TEMPLATE_KEY,
        name: 'UK delivery booking request',
        category: 'Freight',
        description: 'Emailed to a UK haulier to ask them to book the collection and delivery they quoted. Its details and a "Confirm the booking" button are appended automatically: the button opens the same page on the supplier portal, where they confirm with their job or booking reference, or decline. Tokens: {forwarder} {sailingDate} (the collection date) {portFrom} {portTo} {service} {containerSize} {price}.',
        subject: 'Delivery booking request – {containerSize} – collection {sailingDate} {portFrom} to {portTo}',
        bodyHtml: [
            FREIGHT_GREETING,
            '<p>Greetings,</p>',
            '<p>Thank you for your quote. We would like to book the collection and delivery below. Please confirm it with your reference using the button, or decline it if you can no longer do it.</p>',
            FREIGHT_SIGNOFF,
        ].join(''),
    },
];
DEFAULT_EMAIL_TEMPLATES.push(...FREIGHT_DELIVERY_TEMPLATES);

// The container email (src/services/forwarder-container-routes.js,
// docs/forwarder-containers.md; seeded by
// 2026-11-23_13_seed_forwarder_container_template.js), category 'Freight' so
// ShipLine's Freight email dialog offers it. Sent by staff from a container's
// FORWARDER tab once it is the forwarder's. The INSIDE of the card, as the
// four above: the sender appends the container, what is still needed and the
// "Open the container" button. Kept out of FREIGHT_TEMPLATES, which the two
// earlier seed migrations loop over.
const FREIGHT_CONTAINER_TEMPLATE_KEY = 'freight_container_details';
const FREIGHT_CONTAINER_TEMPLATE = {
    key: FREIGHT_CONTAINER_TEMPLATE_KEY,
    name: 'Freight container details',
    category: 'Freight',
    description: 'Emailed to a freight forwarder about a container that is theirs, to ask for its container number, the expected loading and departure dates, their invoice, photos of the loading and the bill of lading. The container, what is still needed and an "Open the container" button are appended automatically: the button opens the container’s page on the supplier portal, which needs a sign-in. Tokens: {forwarder} {containerName} {bookingRef}.',
    subject: 'Container {containerName} – details needed / 集装箱 {containerName} 资料',
    bodyHtml: [
        FREIGHT_GREETING,
        '<p>Greetings,</p>',
        '<p>Container <strong>{containerName}</strong> is with you. Please use the button below to give us its container number and the expected loading and departure dates, and to send us your invoice, photos of the loading and the bill of lading.</p>',
        '<p>您好，</p>',
        '<p>集装箱 <strong>{containerName}</strong> 由贵司承运。请点击下方按钮，填写柜号及预计装柜、开船日期，并上传贵司发票、装柜照片和提单。</p>',
        FREIGHT_SIGNOFF,
    ].join(''),
};
DEFAULT_EMAIL_TEMPLATES.push(FREIGHT_CONTAINER_TEMPLATE);

// "Here are the clearance instructions for a container" (docs/clearance-instructions.md;
// seeded by 2026-11-24_23_seed_freight_clearance_template.js). Sent from ShipLine's
// clearance instructions dialog to the forwarder that handles the container's customs,
// as a link: the sheet is never attached (the user, 2026-11-27; the stored row is
// reworded by 2026-11-27_50_clearance_link_only.js). The sender appends a fixed block
// under this body: the container, the file's name, and the button to the container's
// page on the supplier portal, where the file is downloaded. {forwarder} {containerName} {bookingRef}
// are HTML-escaped by the sender ({bookingRef} is always empty here: a booking reference
// is the freight forwarder's own).
const FREIGHT_CLEARANCE_TEMPLATE_KEY = 'freight_clearance_instructions';
const FREIGHT_CLEARANCE_TEMPLATE = {
    key: FREIGHT_CLEARANCE_TEMPLATE_KEY,
    name: 'Freight clearance instructions',
    category: 'Freight',
    description: 'Emailed to the forwarder that handles a container’s customs, with a link to our clearance instructions on the supplier portal (the goods by commercial invoice, their commodity codes, weights, volume and value). No file is sent with the email: the forwarder downloads it from the container’s page. The container, the file’s name and the button to that page are added under this text. Tokens: {forwarder}, {containerName}.',
    subject: 'Container {containerName} – clearance instructions / 集装箱 {containerName} 清关资料',
    bodyHtml: [
        FREIGHT_GREETING,
        '<p>Greetings,</p>',
        '<p>Our clearance instructions for container <strong>{containerName}</strong> are on the container’s page on our supplier portal. Please sign in there to view and download them.</p>',
        '<p>您好，</p>',
        '<p>集装箱 <strong>{containerName}</strong> 的清关资料已发布在我们供应商门户的集装箱页面，请登录查看和下载。</p>',
        FREIGHT_SIGNOFF,
    ].join(''),
};
DEFAULT_EMAIL_TEMPLATES.push(FREIGHT_CLEARANCE_TEMPLATE);

// "Our answer to your customs entry" (docs/forwarder-containers.md "The customs entry, in
// two steps"; seeded by 2026-12-01_30_seed_freight_customs_answer_template.js). Sent when
// our team approve or decline a DRAFT customs entry, or approve or ask for changes to the
// SUBMITTED one, on a container's FORWARDER tab, to the contacts of the forwarder that
// handles its customs. One template for the four answers: the sender appends a fixed block
// under this body with the container, the file, the answer, our note and what to do next,
// and the button to the container's page. {forwarder} {containerName} {document} (draft
// customs entry / customs entry) and {answer} (approved / declined / changes needed) are
// HTML-escaped by the sender.
const FREIGHT_CUSTOMS_ANSWER_TEMPLATE_KEY = 'freight_customs_answer';
const FREIGHT_CUSTOMS_ANSWER_TEMPLATE = {
    key: FREIGHT_CUSTOMS_ANSWER_TEMPLATE_KEY,
    name: 'Freight customs entry answer',
    category: 'Freight',
    description: 'Emailed to the forwarder that handles a container’s customs when we answer a customs file they uploaded: a draft entry approved or declined, or the submitted entry approved or sent back for changes. The container, the file, our answer, our note and what to do next are added under this text, with the button that opens the container’s page on the supplier portal. Tokens: {forwarder} {containerName} {document} {answer}.',
    subject: 'Container {containerName} – {document} {answer} / 集装箱 {containerName} 报关单核对结果',
    bodyHtml: [
        FREIGHT_GREETING,
        '<p>Greetings,</p>',
        '<p>We have checked the {document} you sent for container <strong>{containerName}</strong> against our documents. Our answer is below.</p>',
        '<p>您好，</p>',
        '<p>我方已将贵司就集装箱 <strong>{containerName}</strong> 提交的报关文件与我方单据核对，结果如下。</p>',
        FREIGHT_SIGNOFF,
    ].join(''),
};
DEFAULT_EMAIL_TEMPLATES.push(FREIGHT_CUSTOMS_ANSWER_TEMPLATE);

// "We are waiting for ready dates" (src/services/ready-date-reminders.js,
// docs/ready-date-reminders.md; seeded by
// 2026-11-18_20_seed_ready_date_reminder_template.js). Sent by the system, not
// from a send dialog: every working day, one email per supplier, while they
// owe us a ready date. The sender appends a fixed block under this body, with
// a section for each reason that applies: the items that need an ESTIMATED
// ready date (final artwork confirmed over a week ago), and the items whose
// estimated date has passed and need the ACTUAL one; each by purchase order,
// then the button to the supplier portal. So the wording here names neither.
// {supplier} {poNumbers} (comma separated) and {count} (the number of items)
// are HTML-escaped by the sender.
const READY_DATE_REMINDER_TEMPLATE_KEY = 'ready_date_reminder';
const READY_DATE_REMINDER_TEMPLATE = {
    key: READY_DATE_REMINDER_TEMPLATE_KEY,
    name: 'Ready date reminder',
    category: 'Supplier portal',
    description: 'Sent automatically to a supplier every working day while a ready date is missing: the estimated ready date, from a week after the final artwork was confirmed (and once the deposit is paid or not required); and the actual ready date, once the estimated date has passed. One email per supplier covers all of their purchase orders. The items that need each date, by purchase order, and a button to the supplier portal are appended automatically. Tokens: {supplier} {poNumbers} {count}.',
    subject: 'Ready dates needed – {poNumbers} / 请填写完成日期',
    bodyHtml: [
        '<div style="font-family:Helvetica,Arial,sans-serif;font-size:14px;color:#222;line-height:1.5;">',
        '<p>Greetings,</p>',
        '<p>We are waiting for <strong>ready dates</strong> for the items listed below. Please sign in to our supplier portal and enter them, so we can plan inspection and shipping.</p>',
        '<p>您好，</p>',
        '<p>我们正在等待以下产品的<strong>完成日期</strong>。请登录我们的供应商门户填写，以便我们安排验货和发运。</p>',
        '<p>Thank you. / 谢谢。</p>',
        '<p>Kind regards, / 此致敬礼<br>Operations Team.<br>JFA Medical Ltd.</p>',
        '</div>',
    ].join(''),
};
DEFAULT_EMAIL_TEMPLATES.push(READY_DATE_REMINDER_TEMPLATE);

// "Your invoice is needed" (src/services/forwarder-invoice-reminders.js,
// docs/forwarder-invoice-reminders.md; seeded by
// 2026-11-30_21_seed_forwarder_invoice_reminder_template.js). Sent by the
// system, not from a send dialog: from two weeks before a container's ETA,
// every other working day, to each forwarder attached to it whose invoice we
// do not have (2026-12-01_11 rewords the stored description, which said
// "once"); one email per forwarder covers every container still due. Category
// 'Supplier portal' (the automatic emails), not 'Freight', so ShipLine's
// Freight email dialog does not offer it. The sender appends a fixed block
// under this body: each container with its ETA and a link to its page, then
// the button to the portal. {forwarder} {containers} (comma separated) and
// {count} (the number of containers) are HTML-escaped by the sender.
const FORWARDER_INVOICE_REMINDER_TEMPLATE_KEY = 'forwarder_invoice_reminder';
const FORWARDER_INVOICE_REMINDER_TEMPLATE = {
    key: FORWARDER_INVOICE_REMINDER_TEMPLATE_KEY,
    name: 'Forwarder invoice reminder',
    category: 'Supplier portal',
    description: 'Sent automatically to a forwarder from two weeks before a container’s ETA, and again every other working day, while we do not have its invoice for that container: it stops once the forwarder uploads the invoice on the supplier portal, or our team file it on the container. One email per forwarder covers every container it still owes an invoice for. The containers, each with its ETA and a link to its page, and a button to the supplier portal are appended automatically. Tokens: {forwarder} {containers} {count}.',
    subject: 'Invoice needed – container {containers} / 请上传发票',
    bodyHtml: [
        FREIGHT_GREETING,
        '<p>Greetings,</p>',
        '<p>The containers listed below are due to arrive within the next two weeks, and we have not yet received your <strong>invoice</strong> for them. Please upload it on our supplier portal, so that we can arrange payment in good time.</p>',
        '<p>您好，</p>',
        '<p>以下集装箱预计将在两周内到港，我们尚未收到贵司的<strong>发票</strong>。请在我们的供应商门户上传，以便我们及时安排付款。</p>',
        FREIGHT_SIGNOFF,
    ].join(''),
};
DEFAULT_EMAIL_TEMPLATES.push(FORWARDER_INVOICE_REMINDER_TEMPLATE);

// "Your invoice does not match the PO" (src/services/invoice-decision-routes.js,
// docs/invoice-po-match.md; seeded by
// 2026-12-01_21_seed_commercial_invoice_rejected_template.js). Sent when our
// team reject a commercial invoice. Every body token is HTML-escaped or built
// by the sender (lib/invoice-po-match.js buildRejectionVars).
const COMMERCIAL_INVOICE_REJECTED_TEMPLATE_KEY = 'commercial_invoice_rejected';
const COMMERCIAL_INVOICE_REJECTED_TEMPLATE = {
    key: COMMERCIAL_INVOICE_REJECTED_TEMPLATE_KEY,
    name: 'Commercial invoice not accepted',
    category: 'Supplier portal',
    description: 'Sent to a supplier when our team reject their commercial invoice because it does not match the purchase order, with the reason and a link to upload a corrected one. Tokens: {invoice} {shipment} {note} {noteHtml} {portalLinkHtml}.',
    subject: 'Corrected invoice needed – {invoice} – shipment {shipment} / 请提供更正后的发票',
    bodyHtml: [
        '<div style="font-family:Helvetica,Arial,sans-serif;font-size:14px;color:#222;line-height:1.5;">',
        '<p>Greetings,</p>',
        '<p>We could not accept your commercial invoice <strong>{invoice}</strong> for shipment {shipment}, because it does not match our purchase order. Please see the reason below and send us a corrected invoice.</p>',
        '<p>您好，</p>',
        '<p>很抱歉，您为货运 {shipment} 提供的商业发票 <strong>{invoice}</strong> 与我们的采购订单不一致，我们未能接受。请查看以下原因，并提供更正后的发票。</p>',
        '{noteHtml}',
        '{portalLinkHtml}',
        '<p>Kind Regards,<br>Operations Team.<br>JFA Medical Ltd.</p>',
        '</div>',
    ].join(''),
};
DEFAULT_EMAIL_TEMPLATES.push(COMMERCIAL_INVOICE_REJECTED_TEMPLATE);

module.exports = {
    COMMERCIAL_INVOICE_REJECTED_TEMPLATE_KEY, COMMERCIAL_INVOICE_REJECTED_TEMPLATE,
    READY_DATE_REMINDER_TEMPLATE_KEY, READY_DATE_REMINDER_TEMPLATE,
    FORWARDER_INVOICE_REMINDER_TEMPLATE_KEY, FORWARDER_INVOICE_REMINDER_TEMPLATE,
    PAYMENT_PROOF_TEMPLATES,
    FORWARDER_PAYMENT_TEMPLATE_KEY, FORWARDER_PAYMENT_TEMPLATE,
    FREIGHT_TEMPLATES, FREIGHT_QUOTE_REQUEST_TEMPLATE_KEY, FREIGHT_BOOKING_REQUEST_TEMPLATE_KEY,
    FREIGHT_BOOKING_CONTENTS_TEMPLATE_KEY, FREIGHT_MOVEMENT_REQUEST_TEMPLATE_KEY,
    FREIGHT_DELIVERY_TEMPLATES, FREIGHT_DELIVERY_REQUEST_TEMPLATE_KEY, FREIGHT_DELIVERY_BOOKING_TEMPLATE_KEY,
    FREIGHT_CONTAINER_TEMPLATE_KEY, FREIGHT_CONTAINER_TEMPLATE,
    FREIGHT_CLEARANCE_TEMPLATE_KEY, FREIGHT_CLEARANCE_TEMPLATE,
    FREIGHT_CUSTOMS_ANSWER_TEMPLATE_KEY, FREIGHT_CUSTOMS_ANSWER_TEMPLATE,
    DEFAULT_EMAIL_TEMPLATES, SUPPLIER_PI_TEMPLATE_KEYS, QC_VISIT_TEMPLATE_KEYS, PO_PORTAL_TEMPLATE_KEY,
    SAMPLE_ORDER_PORTAL_TEMPLATE_KEY,
    SIGNED_PI_TEMPLATE_KEY,
    FILE_TRANSFER_TEMPLATE_KEY, FILE_TRANSFER_TEMPLATE,
    ARTWORK_CONFIRMATION_TEMPLATE_KEY, ARTWORK_CONFIRMATION_TEMPLATE,
    REQUEST_TO_SEND_PORTAL_TEMPLATE_KEY, REQUEST_TO_SEND_PORTAL_TEMPLATE,
    REQUEST_TO_SEND_UPDATE_PORTAL_TEMPLATE_KEY, REQUEST_TO_SEND_UPDATE_PORTAL_TEMPLATE,
};
